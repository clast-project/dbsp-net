// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// A real program run by several groups of workers that reach each other only through encoded messages
// (docs/design-distributed.md, D14). Required, against the same program in one circuit over LocalExchange:
//   1. every worker's output delta and view is the same after every tick, row for row and in the same order, for every
//      placement of the workers;
//   2. when a worker receives its sources in another order, the rows are still the same, as sets;
//   3. when messages are late, out of order, there twice, or of an earlier cluster, it is all as in 1, also when links are often full and
//      most of what is received goes through a file;
//   4. when a message is lost, every group fails, and the cluster's next life gives 1;
//   5. ingest errors and late rows are counted the same.
using System.Globalization;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using Xunit;
using Layout = DbspNet.Tests.Circuit.CodecExchangeProgramTests.Layout;

namespace DbspNet.Tests.Circuit;

public class ClusterProgramTests
{
    private const int Ticks = 9;

    private static readonly string[] Views = CodecExchangeProgramTests.Views;

    // "0 1|2 3": the workers of each group.
    internal static ClusterPlacement Placement(string text) =>
        new([.. text.Split('|').Select(g => g.Split(' ').Select(int.Parse).ToArray())]);

    public static TheoryData<Layout, string> Cases
    {
        get
        {
            var data = new TheoryData<Layout, string>();
            foreach (var layout in Enum.GetValues<Layout>())
            {
                data.Add(layout, "0 1|2 3");
            }

            foreach (var placement in new[] { "0|1|2|3", "1 3|0 2", "3|0 1 2", "0 1 2 3", "0|1", "1|0 2" })
            {
                data.Add(Layout.Default, placement);
            }

            data.Add(Layout.Broadcast, "3|0 1 2");
            data.Add(Layout.SomeSpilled, "0|1|2|3");
            data.Add(Layout.Spilled, "0|1");
            return data;
        }
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void EveryTick_IsWhatOneCircuitGives(Layout layout, string groups) => Compare(layout, groups, network: null);

    /// <summary>The same, with a control side that the groups reach over connections of their own: what it says and hears comes as bytes.</summary>
    [Theory]
    [InlineData(Layout.Default, "3|0 1 2")]
    [InlineData(Layout.Broadcast, "0|1|2|3")]
    [InlineData(Layout.Spilled, "0|1")]
    public void WithControlOverTcp_EveryTickIsWhatOneCircuitGives(Layout layout, string groups) => Compare(layout, groups, network: null, control: true);

    /// <summary>The workers cannot tell a transport with faults from a perfect one. The first case is a cluster's second life: rows
    /// of the first, which had others, still come.</summary>
    [Theory]
    [InlineData(Layout.Default, "0 1|2 3", 11, true, 3, 2000, false)]
    [InlineData(Layout.Default, "0|1|2|3", 12, false, 2, 0, true)]
    [InlineData(Layout.Spilled, "0|1", 13, false, 5, 8000, false)]
    public void LateRepeatedAndOldMessages_ChangeNothing(Layout layout, string groups, long seed, bool secondLife, int capacity, long inbox, bool control)
    {
        var placement = Placement(groups);
        var network = new InMemoryNetwork(placement.Groups, new NetworkFaults(seed, Kept: secondLife ? 5 : 0)) { Capacity = capacity };
        if (secondLife)
        {
            using var first = new SimulatedCluster(placement, (shape, _) => CodecExchangeProgramTests.Compile(layout, shape), network: network);
            for (var tick = 0; tick < 2; tick++)
            {
                first.AdvanceClock(CodecExchangeProgramTests.Clock(tick + 3));
                first.Push(p => CodecExchangeProgramTests.PushTick(p, tick + 3));
                first.Step();
            }
        }

        Compare(layout, groups, network, inbox, control: control);
        Assert.True(network.Spilled > 0, "nothing went to a file");
        var met = network.Met;
        Assert.True(met.HeldBack > 0, "no message was overtaken");
        Assert.True(met.Duplicates > 0, "no copy came in its tick");
        Assert.True(met.FinishedTick > 0, "no copy came after its tick");
        Assert.Equal(secondLife, met.OlderIncarnation > 0);
    }

    /// <summary>A message of the third tick is lost among late and repeated ones: the cluster fails and names it, and its next life starts over.</summary>
    [Fact]
    public void ALostMessage_FailsTheCluster_AndTheNextOneStartsOver()
    {
        var placement = Placement("0 1|2 3");
        var network = new InMemoryNetwork(placement.Groups, new NetworkFaults(14)) { Capacity = 3 };
        using (var first = new SimulatedCluster(placement, (shape, _) => CodecExchangeProgramTests.Compile(Layout.Default, shape), network: network, inbox: 500))
        {
            network.Tamper = (_, m) => m is { Tick: 3, Exchange: 5, Source: 2, Position: 0 } ? [] : [m];
            for (var tick = 0; ; tick++)
            {
                first.AdvanceClock(CodecExchangeProgramTests.Clock(tick));
                first.Push(p => CodecExchangeProgramTests.PushTick(p, tick));
                if (tick == 2)
                {
                    break;
                }

                first.Step();
            }

            Assert.StartsWith("Tick 3 of the cluster hung: a message from group 1 to group 0 was lost: message 0 of worker 2 in exchange 5 (",
                ClusterTests.Verdict(first, Record.Exception(first.Step)!), StringComparison.Ordinal);
        }

        network.Tamper = null;
        Compare(Layout.Default, "0 1|2 3", network);
    }

    /// <summary>The same over real connections, on one machine and in one process: with the shipped sizes, and with a queue, a waiting room and an
    /// inbox that have no room, over connections with small buffers, so every sender and reader waits.</summary>
    [Theory]
    [InlineData(Layout.Default, "0 1|2 3", false, true)]
    [InlineData(Layout.Default, "0|1|2|3", true, false)]
    [InlineData(Layout.Broadcast, "3|0 1 2", false, false)]
    [InlineData(Layout.Spilled, "0|1", true, true)]
    public void OverTcp_EveryTickIsWhatOneCircuitGives(Layout layout, string groups, bool tight, bool control)
    {
        using var tcp = new TcpNetwork(Placement(groups).Groups) { Tight = tight };
        Compare(layout, groups, network: null, inbox: tight ? 0 : null, tcp, control);
        Assert.True(tcp.Bytes > 0);
        Assert.Equal(tight, tcp.Waits > 0);
    }

    private static void Compare(Layout layout, string groups, InMemoryNetwork? network, long? inbox = null, TcpNetwork? tcp = null, bool control = false)
    {
        using var spill = CodecExchangeProgramTests.Spill(layout);
        var placement = Placement(groups);
        using var whole = CodecExchangeProgramTests.Compile(layout, ExecutionShape.SingleProcess(placement.Workers));
        using var cluster = new SimulatedCluster(placement, (shape, _) => CodecExchangeProgramTests.Compile(layout, shape), network: network, inbox: inbox, tcp: tcp, control: ClusterTests.Control(control));
        for (var tick = 0; tick < Ticks; tick++)
        {
            Step(whole, cluster, tick);
            foreach (var view in Views)
            {
                var (one, width) = (whole.Outputs[view], whole.Outputs[view].Schema.Count);
                var (deltas, views) = (cluster.ShardDeltas(view), cluster.ShardViews(view));
                for (var w = 0; w < placement.Workers; w++)
                {
                    Same(one.ShardDeltas[w], deltas[w], width, $"{view}: worker {w}'s delta differs after tick {tick}");
                    Same(one.ShardViews[w], views[w], width, $"{view}: worker {w}'s view differs after tick {tick}");
                }

                Assert.True(one.CurrentDelta.Equals(cluster.CurrentDelta(view)), $"{view}: the delta differs after tick {tick}");
                Assert.True(one.CurrentView.Equals(cluster.CurrentView(view)), $"{view}: the view differs after tick {tick}");
            }

            cluster.AssertNoFile();
            if (network is null)
            {
                cluster.AssertNoFrameHeld();
            }
        }

        Assert.All(Views, v => Assert.False(cluster.CurrentView(v).IsEmpty, $"{v} is empty: the test exercises nothing"));

        // One group has nobody to send to.
        Assert.Equal(placement.Groups > 1, (tcp?.Messages ?? cluster.Network.Messages) > 0);
        if (layout == Layout.Broadcast && tcp is null)
        {
            Assert.True(cluster.Network.Broadcasts > 0);
        }
    }

    private static void Same(
        IEnumerable<KeyValuePair<StructuralRow, Z64>> expected, IEnumerable<KeyValuePair<StructuralRow, Z64>> actual, int width, string what) =>
        Assert.True(CodecExchangeProgramTests.Lines(expected, width).SequenceEqual(CodecExchangeProgramTests.Lines(actual, width)), what);

    private static void Step(ParallelCompiledProgram whole, SimulatedCluster cluster, int tick)
    {
        whole.AdvanceClock(CodecExchangeProgramTests.Clock(tick));
        cluster.AdvanceClock(CodecExchangeProgramTests.Clock(tick));
        CodecExchangeProgramTests.PushTick(whole, tick);
        cluster.Push(p => CodecExchangeProgramTests.PushTick(p, tick));
        whole.Step();
        cluster.Step();
    }

    /// <summary>Nothing relies on which source a worker hears first (D4's order is a convenience): the rows are the same, though
    /// not their order.</summary>
    [Theory]
    [InlineData(Layout.Default, "0|1|2|3", 1)]
    [InlineData(Layout.Default, "0 1|2 3", 2)]
    [InlineData(Layout.FusedJoins, "1 3|0 2", 3)]
    [InlineData(Layout.Broadcast, "3|0 1 2", 4)]
    [InlineData(Layout.SomeSpilled, "0 1|2 3", 5)]
    public void SourcesInAnotherOrder_GiveTheSameRows(Layout layout, string groups, int seed)
    {
        using var spill = CodecExchangeProgramTests.Spill(layout);
        var placement = Placement(groups);
        var permuted = 0;
        int[] Order(long tick, int exchange, int worker)
        {
            var sources = Enumerable.Range(0, placement.Workers).ToArray();
            new Random((seed * 1_000_003) + ((int)tick * 7919) + (exchange * 101) + worker).Shuffle(sources);
            Interlocked.Add(ref permuted, sources[0] == 0 ? 0 : 1);
            return sources;
        }

        using var whole = CodecExchangeProgramTests.Compile(layout, ExecutionShape.SingleProcess(placement.Workers));
        using var cluster = new SimulatedCluster(placement, (shape, _) => CodecExchangeProgramTests.Compile(layout, shape), Order);
        for (var tick = 0; tick < Ticks; tick++)
        {
            Step(whole, cluster, tick);
            foreach (var view in Views)
            {
                var (deltas, views) = (cluster.ShardDeltas(view), cluster.ShardViews(view));
                for (var w = 0; w < placement.Workers; w++)
                {
                    SameSet(whole.Outputs[view].ShardDeltas[w], deltas[w], $"{view}: worker {w}'s delta differs after tick {tick}");
                    SameSet(whole.Outputs[view].ShardViews[w], views[w], $"{view}: worker {w}'s view differs after tick {tick}");
                }
            }
        }

        Assert.True(permuted > 100);
    }

    private static void SameSet(IEnumerable<KeyValuePair<StructuralRow, Z64>> expected, IEnumerable<KeyValuePair<StructuralRow, Z64>> actual, string what) =>
        Assert.True(Sorted(expected).SequenceEqual(Sorted(actual)), what);

    // Doubles to 9 digits: a sum of them depends on the order.
    private static IEnumerable<string> Sorted(IEnumerable<KeyValuePair<StructuralRow, Z64>> rows) =>
        rows.Select(kv => string.Join("|", Enumerable.Range(0, kv.Key.Count).Select(i => kv.Key[i] switch
        {
            null => "<null>",
            double d => d.ToString("G9", CultureInfo.InvariantCulture),
            var v => Convert.ToString(v, CultureInfo.InvariantCulture),
        })) + " x" + kv.Value.Value).Order(StringComparer.Ordinal);

    /// <summary>A push large enough to be split on several threads: each group queues its own workers' rows, and no others.</summary>
    [Theory]
    [InlineData("1 3|0 2")]
    [InlineData("3|0 1 2")]
    public void ALargePush_ReachesEachWorkerOnce(string groups)
    {
        const string Query = "SELECT k, v FROM t WHERE v >= 0"; // no exchange, so a worker's view is what it was given
        const int N = ShardedInputHandle<StructuralRow, Z64>.ParallelSplitThreshold + 500;
        object?[][] columns = [[.. Enumerable.Range(0, N).Select(i => (object?)i)], [.. Enumerable.Range(0, N).Select(i => (object?)(i % 7))]];
        using var whole = ClusterTests.Compile(ExecutionShape.SingleProcess(4), Query);
        using var cluster = new SimulatedCluster(Placement(groups), (shape, _) => ClusterTests.Compile(shape, Query));
        whole.Table("t").PushColumns(columns, null, N);
        cluster.Push(p => p.Table("t").PushColumns(columns, null, N));
        whole.Step();
        cluster.Step();
        var (deltas, expected) = (cluster.ShardDeltas("q0"), whole.Outputs["q0"].ShardDeltas);
        Assert.Equal(N, deltas.Sum(d => d.Count));
        for (var w = 0; w < 4; w++)
        {
            Same(expected[w], deltas[w], 2, $"worker {w} was given other rows");
        }
    }

    /// <summary>Every group rejects the same rows, logs its workers' share of them, and counts them all. The late rows' count is
    /// the cluster's, and is published a tick later.</summary>
    [Fact]
    public void BadAndLateRows_AreCountedAsInOneCircuit()
    {
        string[] sql =
        [
            "CREATE TABLE e (t BIGINT NOT NULL LATENESS 10, v INT)",
            "CREATE VIEW late AS SELECT t, COUNT(*) AS n FROM e GROUP BY t",
            "CREATE VIEW bad AS SELECT message, COUNT(*) AS n FROM error_view GROUP BY message",
        ];
        ParallelCompiledProgram Compile(ExecutionShape shape)
        {
            Assert.True(SqlProgram.TryCompileParallel(
                sql, new HashSet<string> { "late", "bad" }, shape, out var p, options: new CompileOptions { IngestErrors = IngestErrorPolicy.Quarantine }));
            return p!;
        }

        using var whole = Compile(ExecutionShape.SingleProcess(4));
        using var cluster = new SimulatedCluster(Placement("0|1 2|3"), (shape, _) => Compile(shape));
        for (var tick = 0; tick < 5; tick++)
        {
            void Push(ParallelCompiledProgram p)
            {
                var rows = Enumerable.Range(0, 20).Select(i => (new object?[] { i == 7 ? null : (long)((tick * 20) + i - (i % 5 == 0 ? 30 : 0)), i }, 1L));
                p.Table("e").Push(tick == 4 ? [] : rows); // the last tick only publishes
            }

            Push(whole);
            cluster.Push(Push);
            whole.Step();
            cluster.Step();
            foreach (var view in new[] { "late", "bad" })
            {
                Assert.Equal(whole.Outputs[view].CurrentView, cluster.CurrentView(view));
            }
        }

        var expected = whole.IngestErrorStats();
        Assert.Equal((4L, true), (Assert.Single(expected).IngestErrors, expected[0].LateRows > 5));
        Assert.All(cluster.Programs, p => Assert.Equal(expected, p.IngestErrorStats()));
    }
}
