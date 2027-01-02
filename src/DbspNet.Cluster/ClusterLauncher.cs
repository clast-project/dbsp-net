// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using DbspNet.Core.Circuit;
using DbspNet.Core.Configuration;
using DbspNet.Core.IO;

namespace DbspNet.Cluster;

/// <summary>How one group's process differs from the launcher's.</summary>
/// <param name="Environment">Variables it gets beside the launcher's own; null takes one away.</param>
/// <param name="Command">What is started; null: <see cref="ClusterOptions.Command"/>.</param>
internal sealed record GroupOptions(IReadOnlyDictionary<string, string?>? Environment = null, ClusterCommand? Command = null);

internal sealed record ClusterOptions
{
    internal required ClusterPlacement Placement { get; init; }

    /// <summary>The same that the started program gives <see cref="ClusterProgram.TryRun"/>.</summary>
    internal required ClusterWorkloads Workloads { get; init; }

    internal required string Workload { get; init; }

    internal string Arguments { get; init; } = "";

    /// <summary>Where the groups write their workers' deltas and views (<see cref="ClusterOutput"/>); null: nowhere.</summary>
    internal string? Output { get; init; }

    /// <summary>By group; null: all are as the launcher.</summary>
    internal Func<int, GroupOptions>? Groups { get; init; }

    /// <summary>What is started, for the guard too.</summary>
    internal ClusterCommand? Command { get; init; }

    internal long Incarnation { get; init; } = 1;

    internal ClusterTimes Times { get; init; } = ClusterTimes.Shipped;

    /// <summary>Given each line that a group writes to its outputs, with the group's number; on several threads.</summary>
    internal Action<int, string>? Heard { get; init; }
}

/// <summary>
/// Runs a cluster as processes on this host, one for each group (docs/design-distributed.md, D2, D9, D13, D14): starts them, sees them end, and leaves nothing of them, also if this process ends first
/// (<see cref="ClusterGuard"/>). The ticks are the <see cref="ClusterCoordinator"/>'s.
/// </summary>
/// <remarks>One thread starts it, runs its ticks and stops it; any may dispose it. When a start or a tick throws, every process has ended.</remarks>
internal sealed class ClusterLauncher : IDisposable
{
    private readonly ClusterOptions _options;
    private readonly ClusterTimes _times;
    private readonly ClusterCoordinator _coordinator;
    private readonly List<(ChildProcess Process, string Spill)> _groups = [];
    private readonly Lock _ending = new();
    private ChildProcess? _guard;
    private bool _ended; // under the lock
    private int _ran; // ticks

    private ClusterLauncher(ClusterOptions options)
    {
        (_options, _times) = (options, options.Times);
        ClusterProgram.RequireSettingsOfTheEnvironment(DbspNetSettings.Configured);
        var workload = options.Workloads(options.Workload, options.Arguments);
        using (workload as IDisposable)
        {
            Input = workload.Fix().Fixed();
        }

        if (Input.Ticks.GroupBy(t => t.Version, StringComparer.Ordinal).FirstOrDefault(v => v.Count() > 1) is { } twice)
        {
            throw new ArgumentException($"two ticks of the input have the version {twice.Key}", nameof(options));
        }

        _coordinator = new ClusterCoordinator(options.Placement.Groups, options.Incarnation, Secret, _times);
    }

    /// <summary>The input, as fixed for every process.</summary>
    internal ClusterInput Input { get; }

    /// <summary>The groups' processes.</summary>
    internal IReadOnlyList<ChildProcess> Groups => [.. _groups.Select(g => g.Process)];

    internal ChildProcess Guard => _guard!;

    /// <summary>Tests: it must be nowhere else.</summary>
    internal ClusterSecret Secret { get; } = ClusterSecret.New();

    /// <summary>See <see cref="ClusterCoordinator.Left"/>.</summary>
    internal int Left => _coordinator.Left;

    /// <summary>Where the control side listened (tests).</summary>
    internal System.Net.IPEndPoint ControlAddress { get; private set; } = null!;

    /// <summary>Starts every process, and returns once the first tick can run.</summary>
    internal static ClusterLauncher Start(ClusterOptions options)
    {
        var cluster = new ClusterLauncher(options);
        try
        {
            cluster.Launch();
            return cluster;
        }
        catch (Exception e)
        {
            throw cluster.Fail(e);
        }
    }

    private void Launch()
    {
        var own = _options.Command ?? ClusterCommand.Own;
        ControlAddress = _coordinator.Address;

        // First, so that no group can outlive this process unseen. What a group does before its first line leaves nothing behind.
        try
        {
            _guard = new ChildProcess("guard", own.StartInfo(ClusterGuard.Verb), heard: null, ended: null);
        }
        catch (ProcessEndedException e)
        {
            throw new InvalidOperationException("the cluster has no guard: " + e.Message, e);
        }

        _guard.Say(new LauncherLine(LauncherWord.Guard, Process: ProcessIdentity.Of(Environment.ProcessId), Spill: SpillDirectory.Root, Grace: _times.Guard).ToLine());
        for (var g = 0; g < _options.Placement.Groups; g++)
        {
            StartGroup(g, own);
        }

        _coordinator.Start();
        if (_guard.Ended(TimeSpan.Zero))
        {
            throw new InvalidOperationException("the cluster has no guard: " + _guard.HowItEnded().Message);
        }

        if (!_guard.FirstLine.Task.Wait(_times.Connect) || _guard.FirstLine.Task.Result != ClusterGuard.Ready)
        {
            throw new InvalidOperationException("the cluster has no guard: its process does not say that it is ready");
        }
    }

    private void StartGroup(int group, ClusterCommand own)
    {
        var options = _options.Groups?.Invoke(group) ?? new GroupOptions();
        var start = (options.Command ?? own).StartInfo(GroupProcess.Verb);
        foreach (var (name, value) in options.Environment ?? new Dictionary<string, string?>())
        {
            if (value is null)
            {
                start.Environment.Remove(name);
            }
            else
            {
                start.Environment[name] = value;
            }
        }

        // Said and not guessed: this process deletes what the group leaves there.
        var spills = start.Environment.TryGetValue(DbspNetSettings.BlockSpillDirVariable, out var set) && !string.IsNullOrWhiteSpace(set) ? Path.GetFullPath(set.Trim()) : Path.GetTempPath();
        start.Environment[DbspNetSettings.BlockSpillDirVariable] = spills;
        ChildProcess process;
        try
        {
            process = new ChildProcess(
                string.Create(CultureInfo.InvariantCulture, $"group-{group}"), start, _options.Heard is { } heard ? line => heard(group, line) : null,
                ended => _coordinator.Exited(group, ended.HowItEnded()));
        }
        catch (ProcessEndedException e)
        {
            throw new GroupFailedException(group, e);
        }

        var spill = SpillDirectory.Of(spills, process.Pid);
        _groups.Add((process, spill));
        if (process.Identity is { } identity)
        {
            _guard!.Say(new LauncherLine(LauncherWord.Started, Process: identity, Spill: spill).ToLine());
        }
        else if (!process.Ended(_times.Control.Word))
        {
            process.Kill(); // nobody could tell later whether it still runs
            throw new GroupFailedException(group, new InvalidOperationException($"the system does not say when its process {process.Pid} started"));
        }

        process.Say(new GroupSpec(
            group, [.. Enumerable.Range(0, _options.Placement.Groups).Select(g => _options.Placement.WorkersOf(g).ToArray())], _options.Incarnation, _coordinator.Address.ToString(),
            _options.Workload, _options.Arguments, Input, _options.Output is { } output ? Path.GetFullPath(output) : null, _times, Secret).ToLine());
    }

    /// <summary>Have every group read that input, and run a tick over it. It is the next of <see cref="Input"/>: the groups know no other, and the circuit's state is that of all before it.</summary>
    internal ClusterTick Tick(TickInput input)
    {
        if (_ran == Input.Ticks.Count || !ReferenceEquals(Input.Ticks[_ran], input))
        {
            throw new ArgumentException(
                $"the tick {input.Version} is not the next of the input that was fixed, which {(_ran == Input.Ticks.Count ? "has no more" : "is " + Input.Ticks[_ran].Version)}", nameof(input));
        }

        _ran++;

        try
        {
            return _coordinator.Tick(input);
        }
        catch (Exception e)
        {
            throw Fail(e);
        }
    }

    /// <summary>The cluster is done: every group says goodbye to the others and ends. Throws if one does not, or if the cluster had failed since the last tick.</summary>
    internal void Stop()
    {
        lock (_ending)
        {
            ObjectDisposedException.ThrowIf(_ended, this);
            if (_coordinator.Failure is { } failure)
            {
                throw Fail(failure);
            }

            _coordinator.Release();
            var problems = End(new LauncherLine(LauncherWord.Stop), _times.Stop);
            for (var g = 0; g < _groups.Count && problems.Count == 0; g++)
            {
                if (_groups[g].Process.ExitCode != 0)
                {
                    problems.Add(new GroupFailedException(g, _groups[g].Process.HowItEnded()));
                }
            }

            if (problems.Count > 0)
            {
                throw problems[0];
            }

            if (_groups.Select(g => g.Process.HearingFailure).FirstOrDefault(f => f is not null) is { } hearing)
            {
                throw new InvalidOperationException("whoever was given the groups' output failed: " + hearing.Message, hearing);
            }
        }
    }

    // Ends every process. Returns what to throw.
    private Exception Fail(Exception failure)
    {
        lock (_ending)
        {
            failure = Explain(failure);
            End(new LauncherLine(LauncherWord.Fail, failure.Message), _times.Failed);
            return failure;
        }
    }

    // That a connection closed is heard before the process that had it is seen to end: how it ended says more.
    private Exception Explain(Exception failure) =>
        failure is GroupFailedException { Peer: null, InnerException: IOException and not (ProcessEndedException or GroupLinkException) } lost && lost.Group < _groups.Count
            && !_ended && _groups[lost.Group].Process is var process && process.Ended(_times.Control.Word)
            ? new GroupFailedException(lost.Group, process.HowItEnded())
            : failure;

    // Under the lock.
    private List<Exception> End(LauncherLine last, TimeSpan patience)
    {
        var problems = new List<Exception>();
        if (_ended)
        {
            return problems;
        }

        _ended = true;
        _coordinator.Release();
        _groups.ForEach(g => g.Process.Say(last.ToLine())); // one that waits for its first line hears this after it
        var limit = new Deadline(patience);
        for (var g = 0; g < _groups.Count; g++)
        {
            var process = _groups[g].Process;
            if (!process.Stopped(limit.Left))
            {
                problems.Add(new GroupFailedException(g, new TimeoutException(string.Create(
                    CultureInfo.InvariantCulture, $"its process {process.Pid} did not end within {patience.TotalSeconds:F0} s, and was killed"))));
                process.Kill();
            }
        }

        var reaped = true;
        foreach (var (process, spill) in _groups)
        {
            if (!process.Ended(TimeSpan.FromSeconds(10)))
            {
                reaped = false; // in the system's hands: left to the guard
                continue;
            }

            if (Directory.Exists(spill))
            {
                SpillDirectory.Delete(spill);
            }

            process.Dispose();
        }

        if (_guard is not null)
        {
            if (reaped)
            {
                _guard.Say(new LauncherLine(LauncherWord.Done).ToLine());
                if (!_guard.Ended(TimeSpan.FromSeconds(5)))
                {
                    _guard.Kill();
                    _guard.Ended(TimeSpan.FromSeconds(5));
                }

                _guard.Dispose();
            }
            else
            {
                _guard.CloseInput(); // it does what it would if this process had ended
            }
        }

        _coordinator.Dispose();
        return problems;
    }

    /// <summary>Ends every process that is left, whatever it does. A tick that runs on another thread throws.</summary>
    public void Dispose()
    {
        _coordinator.Release();
        lock (_ending)
        {
            End(new LauncherLine(LauncherWord.Fail, "the cluster is no longer wanted"), _times.Failed);
        }
    }
}
