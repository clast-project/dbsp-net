// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Linear;
using DbspNet.Core.Operators.Stateful;

namespace DbspNet.Tests.Circuit;

/// <summary>
/// The step-boundary collectives (docs/design-distributed.md, D8(c)). Several partial circuits stand for the processes of a
/// cluster, driven by "go" and "done" alone, over a circuit with no exchange (which would need a transport). In one process
/// the global id is the local index, so only these see the two mixed up, or a process that combines its own workers and no
/// others.
/// </summary>
public class StepBoundaryTests
{
    private const long Lateness = 7;

    private sealed record Event(long Time, long Id);

    private static ZSet<Event, Z64> Delta(IEnumerable<Event> rows) => ZSet.FromEntries(rows.Select(r => (r, Z64.One)));

    private static int WorkerOf(Event e, int workers) => (int)(e.Id % workers);

    /// <summary>LATENESS with its drop count, then a filter on the clock, then one that throws on a poison row.</summary>
    private sealed class Process : IDisposable
    {
        internal Process(ExecutionShape shape)
        {
            Circuit = ParallelCircuit.Build(shape, b =>
            {
                var (_, s) = b.ZSetInput<Event, Z64>("in");
                var frontier = new MutableFrontier();
                Frontiers.Add(frontier);
                var (enforced, _, dropped) = b.EnforceLatenessWithLate(s, e => e.Time, Lateness, frontier);
                Dropped = dropped;
                var recent = b.TemporalFilter(enforced, e => e.Time, null, false, 5, false, b.LogicalClock);
                b.Output(b.Filter(recent, e => e.Time != Poison ? true : throw new InvalidOperationException("poison")), "out");
            });
        }

        internal const long Poison = 1_000_000;

        internal ParallelCircuit Circuit { get; }

        internal List<MutableFrontier> Frontiers { get; } = [];

        internal Func<long> Dropped { get; private set; } = null!;

        internal void Push(IEnumerable<Event> rows)
        {
            foreach (var shard in rows.GroupBy(e => WorkerOf(e, Circuit.Workers)))
            {
                if (Circuit.Shape.LocalIndexOf(shard.Key) >= 0)
                {
                    Circuit.WorkerInput<ZSet<Event, Z64>>("in", shard.Key).Push(Delta(shard));
                }
            }
        }

        internal ZSet<Event, Z64> Output => Enumerable.Range(0, Circuit.Shape.LocalWorkers)
            .Select(i => Circuit.WorkerOutput<ZSet<Event, Z64>>("out", Circuit.Shape.GlobalId(i)).Current)
            .Aggregate(ZSet<Event, Z64>.Empty, (a, b) => a + b);

        public void Dispose() => Circuit.Dispose();
    }

    /// <summary>A control plane over <paramref name="processes"/>, which sends each no more than "go".</summary>
    private sealed class Cluster(int workers, int[][] processes) : IDisposable
    {
        private readonly BoundaryCombiner _combiner = new([CollectiveKind.Max, CollectiveKind.Sum], processes.Length);
        private long _tick;

        internal Process[] Processes { get; } = [.. processes.Select(ids => new Process(ExecutionShape.Partial(workers, ids)))];

        internal BoundaryResult Last => _combiner.Last;

        internal void Step(IReadOnlyList<Event> rows, long clock)
        {
            var go = new TickGo(++_tick, clock, Last);
            var dones = new List<TickDone>();
            foreach (var p in Processes)
            {
                p.Push(rows);
                dones.Add(p.Circuit.RunTick(go));
            }

            dones.Reverse(); // "done" arrives in any order
            _combiner.Combine(dones.ToArray());
        }

        /// <summary>What a checkpoint's "prepare" does first.</summary>
        internal void Prepare()
        {
            foreach (var p in Processes)
            {
                p.Circuit.Boundary.Apply(Last);
            }
        }

        internal ZSet<Event, Z64> Output => Processes.Select(p => p.Output).Aggregate((a, b) => a + b);

        public void Dispose()
        {
            foreach (var p in Processes)
            {
                p.Dispose();
            }
        }
    }

    public static TheoryData<int[][]> Placements => new()
    {
        { [[0, 1, 2, 3]] },
        { [[0, 1], [2, 3]] },
        { [[1, 3], [0, 2]] },
        { [[3], [0, 1, 2]] },
        { [[2], [0], [3], [1]] },
    };

    [Theory]
    [MemberData(nameof(Placements))]
    public void AClusterMatchesOneProcess_TickByTick(int[][] placement)
    {
        using var cluster = new Cluster(4, placement);
        using var whole = new Process(ExecutionShape.SingleProcess(4));
        using var serial = new Process(ExecutionShape.SingleProcess(1));
        var random = new Random(placement.Length);
        var time = 0L;
        for (var tick = 0; tick < 60; tick++)
        {
            time += random.Next(0, 5);

            // At first only worker 0 has rows, after a tick without any: the others have seen no value.
            var rows = Enumerable.Range(0, tick == 0 ? 0 : random.Next(0, 8))
                .Select(i => new Event(time - random.Next(0, 14) - 100, tick < 4 ? 4 * (8 * tick + i) : 8 * tick + i))
                .ToList();
            var clock = time - 98;
            cluster.Step(rows, clock);
            foreach (var one in new[] { whole, serial })
            {
                one.Push(rows);
                one.Circuit.AdvanceTime(clock);
                one.Circuit.Step();
                Assert.Equal(one.Output, cluster.Output);
            }

            Assert.All(cluster.Processes, p => Assert.Equal(clock, p.Circuit.LogicalTime));

            // Every other tick, the next "go" is what brings the result.
            if (tick % 2 == 0)
            {
                cluster.Prepare();
                Assert.All(cluster.Processes.SelectMany(p => p.Frontiers), f => Assert.Equal(serial.Frontiers[0].Value, f.Value));
                Assert.All(cluster.Processes, p => Assert.Equal(serial.Dropped(), p.Dropped()));
            }

            Assert.All(whole.Frontiers, f => Assert.Equal(serial.Frontiers[0].Value, f.Value));
            Assert.Equal(serial.Dropped(), whole.Dropped());
        }

        Assert.InRange(serial.Dropped(), 10, 200);
    }

    [Fact]
    public void AnyGroupingCombinesToTheSameValue()
    {
        var random = new Random(7);
        for (var n = 0; n < 500; n++)
        {
            foreach (var kind in Enum.GetValues<CollectiveKind>())
            {
                // Below zero (0 is not the identity of Max), past a long, and missing.
                var values = Enumerable.Range(0, random.Next(1, 9))
                    .Select(_ => random.Next(3) == 0 ? default : CollectiveValue.Of((Int128)random.NextInt64() * 4 - ((Int128)long.MaxValue * 5)))
                    .ToList();
                var seen = values.Where(v => v.HasValue).Select(v => v.Value).ToList();
                var expected = seen.Count == 0 ? default
                    : CollectiveValue.Of(kind == CollectiveKind.Max ? seen.Max() : seen.Aggregate((a, b) => a + b));

                var groups = random.Next(1, 4);
                var partials = Enumerable.Range(0, groups)
                    .Select(g => new TickDone(5, [values.Where((_, i) => i % groups == g).Aggregate(default(CollectiveValue), (a, b) => CollectiveValue.Combine(kind, a, b))]))
                    .ToArray();
                var result = new BoundaryCombiner([kind], groups).Combine(partials);
                Assert.Equal(5, result.Tick);
                Assert.Equal(expected, Assert.Single(result.Values!));
            }
        }
    }

    [Fact]
    public void ACombine_RefusesAnIncompleteOrMixedSet_AndKeepsTheLastResult()
    {
        var combiner = new BoundaryCombiner([CollectiveKind.Max], 2);
        Assert.Null(combiner.Last.Values);
        combiner.Combine([new(1, [CollectiveValue.Of(10)]), new(1, [CollectiveValue.Of(20)])]);

        Assert.Throws<InvalidOperationException>(() => combiner.Combine([new(2, [CollectiveValue.Of(99)])]));
        Assert.Throws<InvalidOperationException>(() => combiner.Combine([new(2, [CollectiveValue.Of(99)]), new(1, [CollectiveValue.Of(99)])]));
        Assert.Throws<InvalidOperationException>(() => combiner.Combine([new(2, [CollectiveValue.Of(99)]), new(2, [])]));
        Assert.Equal(1, combiner.Last.Tick);
        Assert.Equal([CollectiveValue.Of(20)], combiner.Last.Values!);
    }

    [Fact]
    public void AResultOfAnotherLength_IsRefused()
    {
        using var p = new Process(ExecutionShape.SingleProcess(2));
        Assert.Throws<InvalidOperationException>(() => p.Circuit.Boundary.Apply(new BoundaryResult(1, [CollectiveValue.Of(5)])));
        Assert.All(p.Frontiers, f => Assert.Equal(long.MinValue, f.Value));
    }

    [Fact]
    public void ATickRunAgain_AppliesItsOwnResult()
    {
        // A circuit restored in place runs a tick number a second time.
        using var p = new Process(ExecutionShape.SingleProcess(2));
        p.Circuit.Boundary.Fold(1);
        p.Circuit.Boundary.Apply(new BoundaryResult(1, [CollectiveValue.Of(100), default]));
        p.Circuit.Boundary.Fold(1);
        p.Circuit.Boundary.Apply(new BoundaryResult(1, [CollectiveValue.Of(200), default]));
        Assert.All(p.Frontiers, f => Assert.Equal(200 - Lateness, f.Value));
    }

    [Fact]
    public void AFaultedTick_CombinesAndAppliesNothing()
    {
        using var p = new Process(ExecutionShape.SingleProcess(2));
        p.Circuit.AdvanceTime(0);
        p.Push([new(100, 0), new(10, 1)]);
        p.Circuit.Step();
        p.Push([new(50, 1)]);
        p.Circuit.Step();
        Assert.Equal(1, p.Dropped());

        // Worker 0 moves its own max and drops a row, then worker 1's filter throws.
        p.Push([new(200, 0), new(20, 2), new(Process.Poison, 1)]);
        Assert.Throws<AggregateException>(p.Circuit.Step);
        Assert.Equal(1, p.Dropped());
        Assert.True(p.Frontiers[0].Value <= 200 - Lateness, "worker 0 adopted the max of a tick that failed");
        Assert.Throws<DbspPoisonedException>(p.Circuit.Step);
        Assert.Throws<DbspPoisonedException>(() => p.Circuit.RunTick(new TickGo(3, 0, default)));
        Assert.Equal(1, p.Dropped());
    }

    [Fact]
    public void AProcessThatFaults_IsNeverDone_AndTheOthersGetNoResult()
    {
        using var cluster = new Cluster(4, [[0, 1], [2, 3]]);
        cluster.Step([new(100, 0), new(10, 3)], 0);
        cluster.Prepare();

        Assert.Throws<AggregateException>(() => cluster.Step([new(300, 0), new(Process.Poison, 3)], 0));
        Assert.Equal(1, cluster.Last.Tick);
        Assert.Equal(CollectiveValue.Of(100), cluster.Last.Values![0]);
        Assert.Equal(100 - Lateness, cluster.Processes[0].Frontiers[1].Value);
    }

    [Fact]
    public void AGoForAnotherTick_IsRefused_BeforeAnythingChanges()
    {
        using var p = new Process(ExecutionShape.Partial(4, 1, 2));
        Assert.Throws<InvalidOperationException>(
            () => p.Circuit.RunTick(new TickGo(2, 50, new BoundaryResult(1, [CollectiveValue.Of(100), default]))));
        Assert.All(p.Frontiers, f => Assert.Equal(long.MinValue, f.Value));
        Assert.Equal(long.MinValue, p.Circuit.LogicalTime);
        Assert.NotNull(p.Circuit.Fault);
    }

    [Fact]
    public void AResultThatCannotBeApplied_PoisonsTheCircuit()
    {
        // The replicas may hold different values: nothing may step or checkpoint them.
        using var pc = ParallelCircuit.Build(2, b => b.JoinGlobalSum(() => long.MaxValue));
        Assert.Throws<OverflowException>(pc.Step);
        Assert.IsType<OverflowException>(pc.Fault);
        Assert.Throws<DbspPoisonedException>(pc.Step);
    }

    [Fact]
    public void AWorkerThatNeverJoined_FailsTheBuild()
    {
        var error = Assert.Throws<InvalidOperationException>(() => ParallelCircuit.Build(ExecutionShape.Partial(4, 1, 3), b =>
        {
            if (b.IsFirstReplica)
            {
                b.JoinGlobalSum(() => 0);
            }
        }));
        Assert.Contains("worker 3 ", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ASerialBuildAndOneWorker_HaveNoCollective()
    {
        Func<long> counter = () => 3;
        RootCircuit.Build(b => Assert.Same(counter, b.JoinGlobalSum(counter)));
        using var one = ParallelCircuit.Build(1, b => Assert.Same(counter, b.JoinGlobalSum(counter)));
        Assert.Empty(one.Boundary.Kinds);

        // One local worker of four does.
        using var process = ParallelCircuit.Build(ExecutionShape.Partial(4, 2), b => Assert.NotSame(counter, b.JoinGlobalSum(counter)));
        Assert.Equal([CollectiveKind.Sum], process.Boundary.Kinds);
    }
}
