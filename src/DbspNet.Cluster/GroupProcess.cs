// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using DbspNet.Core.Circuit;
using DbspNet.Core.Configuration;
using DbspNet.Sql.Compiler;

namespace DbspNet.Cluster;

/// <summary>
/// One group of a cluster, as a process (docs/design-distributed.md, D2 and D14). What it is comes on its standard input (<see cref="GroupSpec"/>), what to do over the control connection. It ends when the launcher says so, when the
/// control side has stopped it, or when either is gone.
/// </summary>
/// <remarks>A group that fails does not end by itself: its connection would close, and the control side, which still asks who it was, would take that for the reason. It waits until it is told, as the others are.</remarks>
internal sealed class GroupProcess : IDisposable
{
    internal const string Verb = "cluster-group";

    /// <summary>It stopped because something failed, here or in another group.</summary>
    internal const int Failed = 1;

    /// <summary>It never was a group: what it was started with is wrong.</summary>
    internal const int NotStarted = 2;

    private readonly GroupSpec _spec;
    private readonly IClusterWorkload _workload;
    private readonly ClusterPlacement _placement;
    private readonly int[] _workers;
    private readonly Dictionary<string, TickInput> _input;
    private TcpGroupTransport? _transport;
    private ParallelCompiledProgram? _program;
    private bool _disposed;

    private GroupProcess(GroupSpec spec, ClusterWorkloads workloads)
    {
        (_spec, _placement) = (spec, new ClusterPlacement(spec.Placement));
        _workers = _placement.WorkersOf(spec.Group).ToArray();
        _input = spec.Input.Ticks.ToDictionary(t => t.Version, StringComparer.Ordinal);
        _workload = workloads(spec.Workload, spec.Arguments);
    }

    internal static int Run(ClusterWorkloads workloads)
    {
        // The terminal sends it to every process of the cluster. The launcher decides what follows.
        using var interrupted = PosixSignalRegistration.Create(PosixSignal.SIGINT, static s => s.Cancel = true);

        using var input = new StreamReader(Console.OpenStandardInput(), new UTF8Encoding(false));
        try
        {
            var spec = GroupSpec.Parse(input.ReadLine() ?? throw new EndOfStreamException("nothing came on the standard input"));
            ClusterProgram.RequireSettingsOfTheEnvironment(DbspNetSettings.Configured);
            var ending = new Ending(spec);
            new Thread(() => ending.Listen(input)) { IsBackground = true, Name = "DbspCluster-launcher" }.Start();

            // Installs the block format, which a compile would miss without an error if nothing had used the module yet.
            RuntimeHelpers.RunModuleConstructor(typeof(DbspNet.Persistence.Blocks.BlockSchema).Module.ModuleHandle);
            using var group = new GroupProcess(spec, workloads);
            return group.Run(ending);
        }
        catch (Exception e)
        {
            ClusterProgram.Say(Console.Error, $"this process could not become a group of a cluster: {e}");
            return NotStarted;
        }
    }

    private int Run(Ending ending)
    {
        var (group, times) = (_spec.Group, _spec.Times);
        using var client = new TcpControlClient(group, _spec.Incarnation, _spec.Secret.Reveal(), times.ControlOfGroup);
        client.Connect(_spec.ControlAddress, times.Connect);
        var agent = new GroupAgent(
            new GroupStart
            {
                Group = group,
                Build = () => ClusterBuild.Facts(),
                Compile = Compile,
                Address = () => _transport!.Address,
                Connect = addresses => _transport!.Connect([.. addresses.Select(a => a!)], times.Links),
                GiveUp = () => _transport!.Dispose(),
            },
            (_, go) => RunTick(go))
        {
            Told = ending.Begin,
        };
        client.Start(agent);

        var why = ending.Await();
        if (why is not null)
        {
            ClusterProgram.Say(Console.Error, $"group {group} stops: {why.Message}");
            agent.Abort(why);
        }
        else if (agent.Busy)
        {
            agent.Abort(new OperationCanceledException("the cluster was stopped in the middle of a tick"));
        }

        client.Dispose(); // as GroupAgent asks: first whatever speaks to it
        agent.Dispose();
        try
        {
            Dispose();
        }
        catch (Exception e)
        {
            ClusterProgram.Say(Console.Error, $"group {group} did not end well: {e}");
            return Failed;
        }

        if ((agent.Failure ?? agent.CleanupFailure) is { } own)
        {
            ClusterProgram.Say(Console.Error, $"group {group} failed: {own}");
            return Failed;
        }

        return why is null ? 0 : Failed;
    }

    /// <summary>Says goodbye to the other groups.</summary>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _program?.Dispose();
        _transport?.Dispose(); // the circuit has, unless there is none
        (_workload as IDisposable)?.Dispose();
    }

    private ParallelCircuit Compile()
    {
        var shape = _placement.Shape(_spec.Group, () =>
        {
            _transport = new TcpGroupTransport(_spec.Group, _placement.Groups, _spec.Incarnation, _spec.Secret.Reveal().Span);
            return new GroupExchanges(_placement, _spec.Group, _transport); // which the circuit disposes, and that the transport
        });
        _program = _workload.Compile(shape, _spec.Input);
        return _program.Circuit;
    }

    private TickDone RunTick(in TickGo go)
    {
        var tick = go.Input is { } version && _input.TryGetValue(version, out var known)
            ? known
            : throw new InvalidDataException($"told to read version {go.Input ?? "(none)"} of the input, which was not fixed when the cluster started");
        var began = Stopwatch.GetTimestamp();
        var counts = new List<TableCount>(tick.Tables.Count);
        foreach (var table in tick.Tables)
        {
            var (split, kept) = Counts(table.Table);
            var read = _workload.Read(_program!, tick, table);
            if (table.Rows is { } rows && read != rows)
            {
                throw new InvalidDataException(string.Create(
                    CultureInfo.InvariantCulture, $"it read {read} rows of version {table.Version} of table {table.Table}, which had {rows} when the cluster started"));
            }

            var (splitNow, keptNow) = Counts(table.Table);
            counts.Add(new TableCount(table.Table, read, unchecked(splitNow - split), unchecked(keptNow - kept)));
        }

        var ingested = Stopwatch.GetTimestamp();
        var done = _program!.RunTick(go);
        var stepped = Stopwatch.GetTimestamp();
        _workload.Write(_program, tick, _workers, _spec.Output);
        return done with
        {
            Report = new TickReport(
                counts, Stopwatch.GetElapsedTime(began, ingested).TotalSeconds, Stopwatch.GetElapsedTime(ingested, stepped).TotalSeconds, Stopwatch.GetElapsedTime(stepped).TotalSeconds),
        };
    }

    // None for a table that no view reads.
    private (long Split, long Kept) Counts(string table) => _program!.Inputs.TryGetValue(table, out var input) ? input.Counts : default;

    /// <summary>When the process is to end, why, and that it does: nothing that hangs in it can keep it longer.</summary>
    private sealed class Ending(GroupSpec spec)
    {
        private readonly object _gate = new();
        private bool _begun;
        private Exception? _why;

        /// <summary>The launcher's words, until it is gone.</summary>
        internal void Listen(StreamReader input)
        {
            try
            {
                while (input.ReadLine() is { } text)
                {
                    var line = LauncherLine.Parse(text);
                    switch (line.Kind)
                    {
                        case LauncherWord.Stop:
                            Begin(why: null, spec.Times.Stop);
                            break;
                        case LauncherWord.Fail:
                            Begin(new OperationCanceledException(line.Why), spec.Times.Failed);
                            break;
                        default:
                            throw new InvalidDataException($"the launcher does not say {line.Kind} to a group");
                    }
                }

                Begin(new ControlLostException("the launcher has ended"), spec.Times.Orphaned);
            }
            catch (Exception e)
            {
                Begin(new ControlLostException("the launcher cannot be understood: " + e.Message, e), spec.Times.Orphaned);
            }
        }

        /// <summary>The control side has stopped the group, or is gone.</summary>
        internal void Begin(Exception why) => Begin(why, why is ControlLostException ? spec.Times.Orphaned : spec.Times.Failed);

        // The first reason stands, and the nearest end: the launcher may go while the group stops.
        private void Begin(Exception? why, TimeSpan within)
        {
            new Thread(() =>
            {
                Thread.Sleep(within);
                ClusterProgram.Say(Console.Error, string.Create(CultureInfo.InvariantCulture, $"group {spec.Group} did not come to its end within {within.TotalSeconds:F0} s, and is killed"));
                using var self = Process.GetCurrentProcess();
                self.Kill(); // not Exit, which waits for handlers. Its files are the launcher's or the guard's to delete
            })
            { IsBackground = true, Name = "DbspCluster-ends" }.Start();
            lock (_gate)
            {
                if (!_begun)
                {
                    (_begun, _why) = (true, why);
                    Monitor.PulseAll(_gate);
                }
            }
        }

        /// <summary>Until it is to end. Returns why; null: because all is done.</summary>
        internal Exception? Await()
        {
            lock (_gate)
            {
                while (!_begun)
                {
                    Monitor.Wait(_gate);
                }

                return _why;
            }
        }
    }
}
