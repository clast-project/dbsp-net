// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// What the groups of a cluster say of their input (docs/design-distributed.md, D9), and how it crosses the control connection.
using DbspNet.Cluster;
using DbspNet.Core.Circuit;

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
        Assert.Equal("table a: group 0 split 4 rows, and group 1 3", Of(Report(("a", 5, 4, 1)), Report(("a", 5, 3, 3))));
        Assert.Equal("table b: of 4 rows the groups together kept 3", Of(Report(("a", 1, 1, 1), ("b", 5, 4, 1)), Report(("a", 1, 1, 0), ("b", 5, 4, 2))));
        Assert.Equal("table b: of 4 rows the groups together kept 5", Of(Report(("a", 1, 1, 1), ("b", 5, 4, 1)), Report(("a", 1, 1, 0), ("b", 5, 4, 4))));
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
        var tick = new ClusterTick(new TickInput("v", null, []), [new TickReport([], 1, 10, 0), new TickReport([], 4, 8, 50)]);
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
        string[] texts = ["v", "V", "..", ".", "", "a/b", "a\\b", "a b", "a%20b", "con", "ü", "Ü", "_", "-"];
        var names = texts.Select(ClusterOutput.Name).ToList();
        Assert.Equal(texts.Length, names.Distinct(StringComparer.OrdinalIgnoreCase).Count());
        Assert.All(names, n => Assert.Matches("^_[a-z0-9_%-]*$", n));
    }

    private sealed class Twice : IClusterWorkload
    {
        public ClusterInput Fix() => new([new("v", null, []), new("v", 1, [])]);

        public DbspNet.Sql.Compiler.ParallelCompiledProgram Compile(ExecutionShape shape, ClusterInput input) => throw new NotSupportedException();

        public long Read(DbspNet.Sql.Compiler.ParallelCompiledProgram program, TickInput tick, TableVersion table) => throw new NotSupportedException();
    }
}
