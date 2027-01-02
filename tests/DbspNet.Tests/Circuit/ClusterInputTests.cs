// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// What the groups of a cluster say of their input (docs/design-distributed.md, D9), and how it crosses the control connection.
using DbspNet.Cluster;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Linear;

namespace DbspNet.Tests.Circuit;

public sealed class ClusterInputTests
{
    private static TickReport Report(params (string Table, long Read, long Split, long Kept)[] tables) => new([.. tables.Select(t => new TableCount(t.Table, t.Read, t.Split, t.Kept))], 1, 2, 3);

    [Fact]
    public void GroupsThatReadTheSame_Agree()
    {
        Assert.Null(TickReport.Difference([null, null], named: false));
        Assert.Null(TickReport.Difference([Report(), Report()], named: true));
        Assert.Null(TickReport.Difference([Report(("a", 5, 4, 1), ("b", 2, 2, 2)), Report(("a", 5, 4, 3), ("b", 2, 2, 0))], named: true));
    }

    [Fact]
    public void GroupsThatDoNot_AreTold()
    {
        static string? Of(TickReport? one, TickReport? two) => TickReport.Difference([one, two], named: false);

        Assert.Equal("group 1 does not say what it read", Of(Report(), null));
        Assert.Equal("group 0 does not say what it read", TickReport.Difference([null, null], named: true));
        Assert.Equal("group 0 does not say what it read", Of(null, Report()));
        Assert.Equal("group 0 read the tables [a], and group 1 [b]", Of(Report(("a", 1, 1, 1)), Report(("b", 1, 1, 0))));
        Assert.Equal("table a: group 0 read 5 rows, and group 1 6", Of(Report(("a", 5, 4, 1)), Report(("a", 6, 4, 3))));
        Assert.Equal("table a: group 0 split rows of weight 4, and group 1 3", Of(Report(("a", 5, 4, 1)), Report(("a", 5, 3, 3))));
        Assert.Equal("table b: of a weight of 4 the groups together kept 3", Of(Report(("a", 1, 1, 1), ("b", 5, 4, 1)), Report(("a", 1, 1, 0), ("b", 5, 4, 2))));
        Assert.Equal("table b: of a weight of 4 the groups together kept 5", Of(Report(("a", 1, 1, 1), ("b", 5, 4, 1)), Report(("a", 1, 1, 0), ("b", 5, 4, 4))));
    }

    [Fact]
    public void WhatIsReadAndReported_CrossesTheConnection()
    {
        static ControlMessage Crossed(ControlMessage m) => ControlMessage.Decode(m.Encode().AsSpan(ControlMessage.PrefixBytes));

        Assert.Equal("v 7", Crossed(ControlMessage.Go(new TickGo(1, 5, default, "v 7"))).ToGo().Input);
        Assert.Null(Crossed(ControlMessage.Go(new TickGo(1, 5, default))).ToGo().Input);
        var report = Crossed(ControlMessage.Done(new TickDone(1, [], Report(("a", 5, 4, 1))))).ToDone().Report!;
        Assert.Equal([new TableCount("a", 5, 4, 1)], report.Tables);
        Assert.Equal((1, 2, 3), (report.Ingest, report.Step, report.Output));
        Assert.Null(Crossed(ControlMessage.Done(new TickDone(1, []))).ToDone().Report);
        Assert.Throws<InvalidDataException>(() => Crossed(ControlMessage.Done(new TickDone(1, [], new TickReport(null!, 1, 2, 3)))).ToDone());
        Assert.Throws<InvalidDataException>(() => Crossed(ControlMessage.Done(new TickDone(1, [], Report((null!, 1, 1, 1))))).ToDone());
    }

    /// <summary>A group that had its input early waits in its step for one that had not. That is no time of the step.</summary>
    [Fact]
    public void IngestAndStep_AreTheLastGroups()
    {
        var tick = new ClusterTick(new TickInput("v", null, []), [new TickReport([], 1, 10, 0), new TickReport([], 4, 8, 50)], 70);
        Assert.Equal(4, tick.Ingest);
        Assert.Equal(8, tick.Step);
    }

    /// <summary>A "go" names its input by the version alone.</summary>
    [Fact]
    public void TwoTicksWithOneVersion_AreRefused()
    {
        var e = Assert.Throws<ArgumentException>(() => ClusterLauncher.Start(new ClusterOptions { Placement = new ClusterPlacement([[0]]), Workloads = (_, _) => new Twice(), Workload = "" }));
        Assert.StartsWith("two ticks of the input have the version v", e.Message, StringComparison.Ordinal);
    }

    /// <summary>Where a file system takes upper and lower case for one too, and nowhere else than in the directory.</summary>
    [Fact]
    public void OutputNames_AreNamesAndDiffer()
    {
        string[] texts = ["v", "V", "..", ".", "", "a/b", "a\\b", "a b", "a%20b", "con", "ü", "Ü", "_", "-", new('V', 90), new('V', 91), new('v', 90)];
        var names = texts.Select(ClusterOutput.Name).ToList();
        Assert.Equal(texts.Length, names.Distinct(StringComparer.OrdinalIgnoreCase).Count());
        Assert.All(names, n => Assert.Matches("^[_=][a-z0-9_%-]{0,149}$", n));
    }

    /// <summary>A group with one worker makes equal rows of a large push one before it splits them, and a group with more does not.</summary>
    [Fact]
    public void WhatIsSplitAndKept_DoesNotDependOnHowItIsPushed()
    {
        var placement = new ClusterPlacement([[0, 1], [2]]);
        const int n = DbspNet.Core.Circuit.ShardedInputHandle<int, Z64>.ParallelSplitThreshold + 3;
        var keys = Enumerable.Range(0, n).Select(i => i / 2).ToArray(); // each twice
        var weights = Enumerable.Range(0, n).Select(i => new Z64(i % 5 == 0 ? -1 : 1)).ToArray();
        (long Split, long Kept) Of(int group, bool rows)
        {
            var shape = placement.Shape(group, () => throw new NotSupportedException());
            var shards = new InputHandle<ZSet<int, Z64>>[shape.LocalWorkers];
            for (var i = 0; i < shards.Length; i++)
            {
                RootCircuit.Build(b => shards[i] = b.ZSetInput<int, Z64>().Handle);
            }

            var handle = new ShardedInputHandle<int, Z64>(shape, shards, k => k);
            if (rows)
            {
                handle.PushRows(keys, weights, n);
            }
            else
            {
                var b = new ZSetBuilder<int, Z64>(n);
                for (var i = 0; i < n; i++)
                {
                    b.Add(keys[i], weights[i]);
                }

                handle.Push(b.Build());
            }

            return handle.Counts;
        }

        var (one, two) = (Of(0, rows: true), Of(1, rows: true));
        Assert.Equal(weights.Sum(w => w.Value), one.Split);
        Assert.Equal(one.Split, two.Split);
        Assert.Equal(one.Split, one.Kept + two.Kept);
        Assert.NotEqual(0, two.Kept);
        Assert.Equal(one, Of(0, rows: false));
        Assert.Equal(two, Of(1, rows: false));
    }

    /// <summary>The rows of a valid input can weigh more than a long holds.</summary>
    [Fact]
    public void WeightsThatDoNotFitTogether_AddUpAllTheSame()
    {
        var reports = new[] { new ClusterPlacement([[0], [1]]) }.SelectMany(p => Enumerable.Range(0, 2).Select(g =>
        {
            InputHandle<ZSet<int, Z64>> shard = null!;
            RootCircuit.Build(b => shard = b.ZSetInput<int, Z64>().Handle);
            var handle = new ShardedInputHandle<int, Z64>(p.Shape(g, () => throw new NotSupportedException()), [shard], k => k);
            handle.Push(ZSet.FromEntries<int, Z64>([(0, new Z64(long.MaxValue)), (1, new Z64(1)), (2, new Z64(long.MaxValue)), (3, new Z64(5))]));
            return Report(("a", 4, handle.Counts.Split, handle.Counts.Kept));
        })).ToList();
        Assert.Null(TickReport.Difference(reports, named: true));
        Assert.NotEqual(reports[0].Tables[0].Kept, reports[0].Tables[0].Split);
    }

    /// <summary>Whoever made the input can go on with its lists.</summary>
    [Fact]
    public void TheFixedInput_DoesNotChange()
    {
        var tables = new List<TableVersion> { new("t", "1", 5) };
        var ticks = new List<TickInput> { new("a", 1, tables), new("b", 2, []) };
        var rows = new Dictionary<string, long> { ["t"] = 5 };
        var input = new ClusterInput(ticks, rows).Fixed();
        ticks.Reverse();
        tables.Clear();
        rows["t"] = 6;
        Assert.Equal(["a", "b"], input.Ticks.Select(t => t.Version));
        Assert.Equal([new TableVersion("t", "1", 5)], input.Ticks[0].Tables);
        Assert.Equal(5, input.RowCounts!["t"]);
        Assert.Throws<NotSupportedException>(() => ((IList<TickInput>)input.Ticks).Clear());
        Assert.Null(new ClusterInput([]).Fixed().RowCounts);
    }

    /// <summary>A group that connects early hears nothing until the last one has: it waits as long as that may take.</summary>
    [Fact]
    public void AGroup_WaitsForTheOthersToConnect()
    {
        var times = ClusterTimes.Shipped with { Silence = TimeSpan.FromSeconds(6) };
        Assert.True(times.ControlOfGroup.Silence > times.Connect);
        Assert.Equal(6, times.Control.Silence.TotalSeconds);
        Assert.True(ClusterTimes.Shipped.ControlOfGroup.Silence > ClusterTimes.Shipped.Connect);
        Assert.Equal(60, (times with { Silence = TimeSpan.FromSeconds(60) }).ControlOfGroup.Silence.TotalSeconds);
    }

    [Fact]
    public void SettingsOfCode_AreRefused()
    {
        ClusterProgram.RequireSettingsOfTheEnvironment(configured: false);
        Assert.Contains("DbspNetSettings.Configure", Assert.Throws<InvalidOperationException>(() => ClusterProgram.RequireSettingsOfTheEnvironment(configured: true)).Message, StringComparison.Ordinal);
        Assert.False(DbspNet.Core.Configuration.DbspNetSettings.Configured); // Configure with the settings in force is none
    }

    private sealed class Twice : IClusterWorkload
    {
        public ClusterInput Fix() => new([new("v", null, []), new("v", 1, [])]);

        public DbspNet.Sql.Compiler.ParallelCompiledProgram Compile(ExecutionShape shape, ClusterInput input) => throw new NotSupportedException();

        public long Read(DbspNet.Sql.Compiler.ParallelCompiledProgram program, TickInput tick, TableVersion table) => throw new NotSupportedException();
    }
}
