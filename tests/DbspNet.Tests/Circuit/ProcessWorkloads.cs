// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using System.Text.Json;
using DbspNet.Cluster;
using DbspNet.Core.Circuit;
using DbspNet.Core.Configuration;
using DbspNet.Sql.Compiler;
using DbspNet.Tests.EndToEnd.RandomPrograms;
using Layout = DbspNet.Tests.Circuit.CodecExchangeProgramTests.Layout;

namespace DbspNet.Tests.Circuit;

/// <summary>What the test assembly runs as a cluster of processes.</summary>
public static class ProcessWorkloads
{
    /// <summary>What goes wrong in one group.</summary>
    public enum What
    {
        /// <summary>Its process is killed.</summary>
        Dies,

        /// <summary>It throws.</summary>
        Throws,

        /// <summary>It never comes back.</summary>
        Hangs,

        /// <summary>It takes two seconds.</summary>
        Dawdles,

        /// <summary>It reads a row less, and says so.</summary>
        ReadsLess,

        /// <summary>It reads a row less, and does not notice: it says that it read them all.</summary>
        LosesRow,

        /// <summary>It compiles with another switch.</summary>
        CompilesOtherwise,
    }

    /// <param name="Where">compile, read, step, or write.</param>
    internal sealed record Trouble(What What, int Group, string Where, int Tick = 0);

    /// <param name="Family">Of a random program.</param>
    /// <param name="Counted">Whether the launcher fixes the row counts of the ticks.</param>
    internal sealed record Arguments(
        Layout Layout = Layout.Default, int Ticks = 9, string? Family = null, long Seed = 0, bool Signed = false, bool Counted = true, Trouble? Trouble = null)
    {
        public override string ToString() => JsonSerializer.Serialize(this);
    }

    internal const string Views = "views";
    internal const string Random = "random";

    /// <summary>In the environment of a process whose workload sets the settings in code.</summary>
    internal const string Configures = "CLUSTER_TEST_CONFIGURES";

    internal static IClusterWorkload Make(string name, string arguments)
    {
        if (Environment.GetEnvironmentVariable(Configures) is not null)
        {
            DbspNetSettings.Configure(new DbspNetSettings { SignedInputs = true });
        }

        var parsed = JsonSerializer.Deserialize<Arguments>(arguments)!;
        IClusterWorkload workload = name switch
        {
            Views => new ViewsWorkload(parsed),
            Random => new RandomWorkload(parsed),
            _ => throw new ArgumentException($"no workload {name}"),
        };
        return parsed.Trouble is { } trouble ? new Troubled(workload, trouble) : workload;
    }

    private static string Version(int tick) => "tick " + tick;

    private static int Tick(TickInput tick) => int.Parse(tick.Version.AsSpan(5), System.Globalization.CultureInfo.InvariantCulture);

    private static long Push(ParallelCompiledProgram program, string table, IReadOnlyList<(object?[] Row, long Weight)> changes)
    {
        if (program.Inputs.TryGetValue(table, out var input))
        {
            input.Push(changes);
        }

        return changes.Count;
    }

    /// <summary>The 26 views of <see cref="CodecExchangeProgramTests"/>.</summary>
    private sealed class ViewsWorkload(Arguments arguments) : IClusterWorkload, IDisposable
    {
        private IDisposable? _spill;
        private bool _disposed;

        public ClusterInput Fix() => new([.. Enumerable.Range(0, arguments.Ticks).Select(t => new TickInput(
            Version(t), CodecExchangeProgramTests.Clock(t),
            [.. CodecExchangeProgramTests.Changes(t).GroupBy(c => c.Table).Select(g => new TableVersion(g.Key, "v" + t, arguments.Counted ? g.Count() : null))]))]);

        public ParallelCompiledProgram Compile(ExecutionShape shape, ClusterInput input)
        {
            _spill = CodecExchangeProgramTests.Spill(arguments.Layout);
            return CodecExchangeProgramTests.Compile(arguments.Layout, shape);
        }

        public long Read(ParallelCompiledProgram program, TickInput tick, TableVersion table) => Push(
            program, table.Table, [.. CodecExchangeProgramTests.Changes(Tick(tick)).Where(c => c.Table == table.Table).Select(c => (c.Row, c.Insert ? 1L : -1L))]);

        public void Dispose()
        {
            ObjectDisposedException.ThrowIf(_disposed, this); // once
            _disposed = true;
            _spill?.Dispose();
        }
    }

    private sealed class RandomWorkload(Arguments arguments) : IClusterWorkload
    {
        private readonly RandomProgram _program = RandomProgram.Generate(TypeFamily.ByName(arguments.Family!), arguments.Seed, arguments.Signed);

        public ClusterInput Fix() => new([.. _program.Ticks.Select((pushes, t) => new TickInput(
            Version(t), null, [.. pushes.GroupBy(p => p.Table).Select(g => new TableVersion(g.Key, "v" + t, g.Sum(p => (long)p.Changes.Count)))]))]);

        public ParallelCompiledProgram Compile(ExecutionShape shape, ClusterInput input)
        {
            var before = SignedInputsMode.Enabled;
            SignedInputsMode.Enabled = arguments.Signed;
            try
            {
                var views = new HashSet<string>(_program.Views.Select(v => v.Name), StringComparer.Ordinal);
                Assert.True(SqlProgram.TryCompileParallel([.. _program.Statements], views, shape, out var program, dialect: _program.Family.Dialect));
                return program!;
            }
            finally
            {
                SignedInputsMode.Enabled = before;
            }
        }

        public long Read(ParallelCompiledProgram program, TickInput tick, TableVersion table)
        {
            var read = 0L;
            foreach (var push in _program.Ticks[Tick(tick)].Where(p => p.Table == table.Table))
            {
                try
                {
                    read += push.Changes.Count;
                    Push(program, push.Table, push.Changes);
                }
                catch (InputContractException) when (push.Violates)
                {
                    // Every process refuses the whole push.
                }
            }

            return read;
        }
    }

    private sealed class Troubled(IClusterWorkload inner, Trouble trouble) : IClusterWorkload, IDisposable
    {
        private int _group;

        public ClusterInput Fix() => inner.Fix();

        public ParallelCompiledProgram Compile(ExecutionShape shape, ClusterInput input)
        {
            _group = shape.Group;
            At("compile", tick: 0);
            var program = inner.Compile(shape, input);
            if (trouble is not { What: What.CompilesOtherwise } || _group != trouble.Group)
            {
                return program;
            }

            program.Dispose();
            var before = RangeRankMode.Enabled;
            RangeRankMode.Enabled = !before;
            try
            {
                return inner.Compile(shape, input);
            }
            finally
            {
                RangeRankMode.Enabled = before;
            }
        }

        public long Read(ParallelCompiledProgram program, TickInput tick, TableVersion table)
        {
            var first = tick.Tables[0] == table;
            if (first)
            {
                At("read", Tick(tick));
                var armed = 1;
                StepFaults.Hook = (_, _, point) =>
                {
                    if (point == StepFaultPoint.InExchange && Interlocked.Exchange(ref armed, 0) == 1)
                    {
                        At("step", Tick(tick));
                    }
                };
            }

            var read = inner.Read(program, tick, table);
            if (first && trouble.What is What.ReadsLess or What.LosesRow && trouble.Group == _group && trouble.Tick == Tick(tick))
            {
                if (trouble.What == What.ReadsLess)
                {
                    return read - 1;
                }

                // One that no other group has: this one splits a row more than they do.
                program.Table(table.Table).Push([(CodecExchangeProgramTests.Changes(Tick(tick)).First(c => c.Table == table.Table).Row, 1L)]);
            }

            return read;
        }

        public void Write(ParallelCompiledProgram program, TickInput tick, IReadOnlyList<int> workers, string? directory)
        {
            At("write", Tick(tick));
            inner.Write(program, tick, workers, directory);
        }

        public void Dispose() => (inner as IDisposable)?.Dispose();

        private void At(string where, int tick)
        {
            if (trouble.Group != _group || trouble.Where != where || trouble.Tick != tick)
            {
                return;
            }

            switch (trouble.What)
            {
                case What.Dies:
                    using (var self = Process.GetCurrentProcess())
                    {
                        self.Kill();
                    }

                    Thread.Sleep(Timeout.Infinite);
                    break;
                case What.Throws:
                    throw new InvalidOperationException("a test's trouble");
                case What.Hangs:
                    Thread.Sleep(Timeout.Infinite);
                    break;
                case What.Dawdles:
                    Thread.Sleep(2000);
                    break;
            }
        }
    }
}

/// <summary>A launcher that is a process of its own, so that a test can kill it.</summary>
internal static class LauncherProcess
{
    internal const string Verb = "cluster-launcher";

    /// <param name="Spills">Of the groups. This process and the guard have another, if the settings make them spill.</param>
    internal sealed record Plan(string Groups, ProcessWorkloads.Arguments Arguments, ClusterTimes Times, string Spills);

    /// <summary>Says which processes it started, then each tick it ran, and then waits.</summary>
    internal static int Run(string plan)
    {
        var p = JsonSerializer.Deserialize<Plan>(plan)!;
        using var cluster = ClusterLauncher.Start(new ClusterOptions
        {
            Placement = ClusterProgramTests.Placement(p.Groups),
            Workloads = ProcessWorkloads.Make,
            Workload = ProcessWorkloads.Views,
            Arguments = p.Arguments.ToString(),
            Times = p.Times,
            Groups = _ => new GroupOptions(new Dictionary<string, string?> { ["DBSPNET_BLOCK_SPILL_DIR"] = p.Spills, [ProcessWorkloads.Configures] = null }),
        });
        Say("processes " + string.Join(" ", cluster.Groups.Append(cluster.Guard).Select(c => c.Pid)));
        foreach (var tick in cluster.Input.Ticks)
        {
            Say("starts " + tick.Version);
            cluster.Tick(tick);
        }

        Say("idle");
        Console.In.ReadLine();
        cluster.Stop();
        Say("stopped");
        return 0;
    }

    private static void Say(string line)
    {
        Console.Out.WriteLine(line);
        Console.Out.Flush();
    }
}
