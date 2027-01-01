// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Concurrent;
using System.Diagnostics;
using DbspNet.Core.Circuit;
using DbspNet.Core.Configuration;
using DbspNet.Tests.Circuit;
using Xunit.Abstractions;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>How a random program runs in a cluster.</summary>
/// <param name="Order">The order in which a worker hears its sources, given the tick, the exchange and the worker; null: ascending.</param>
/// <param name="Network">Made for each run, so that the same faults come again.</param>
/// <param name="Inbox">The bytes that a group holds of what it received; null: the setting's.</param>
internal sealed record ClusterRun(ClusterPlacement Placement, Func<long, int, int, int[]>? Order, Func<InMemoryNetwork> Network, long? Inbox)
{
    /// <summary>Real connections, instead of <see cref="Network"/>; null: none. Made for each run.</summary>
    public Func<TcpNetwork>? Tcp { get; init; }

    /// <summary>The groups reach their control side over connections too.</summary>
    public bool ControlOverTcp { get; init; }
}

/// <summary>
/// The random programs in the groups of a simulated cluster (docs/design-distributed.md, D14): each must equal the serial program,
/// which must equal the batch oracle, after every tick (<see cref="ProgramOracle"/>). The seed picks the worker count, which
/// workers share a group, for half of the programs an order of its own in which each worker hears its sources, and for half a
/// network that delays messages and delivers some twice. For half the links hold only a few messages, and for three in four the groups have
/// little or no room for what they receive. Every other seed's control side is reached over connections, up to a limit. The nightly runs a quarter as many programs as of the plain oracle.
/// </summary>
[Trait("Category", "RandomPrograms")]
public sealed class ClusterRandomProgramTests(ITestOutputHelper output)
{
    private const int PrPrograms = 15;

    // For each family. A closed connection keeps its port for up to a minute, and a machine has some 16,000 to 28,000 to give.
    private const int MostOverTcp = 100;

    public static TheoryData<string, bool> Families()
    {
        var data = new TheoryData<string, bool>();
        foreach (var f in TypeFamily.All.Concat(TypeFamily.Edge).Concat(TypeFamily.Ingest).Select(f => f.Name).Distinct())
        {
            data.Add(f, false);
            data.Add(f, true);
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Families))]
    public void AClusterEqualsTheSerialProgram(string family, bool signedStream) => Run(family, signedStream, tcp: false);

    /// <summary>The same programs, placements, orders and inboxes over real connections, in one process. No faults: TCP has none of those. A third as many programs, up to a limit, and
    /// for half of them every queue is as short as it can be.</summary>
    [Theory]
    [MemberData(nameof(Families))]
    public void AClusterOverTcpEqualsTheSerialProgram(string family, bool signedStream) => Run(family, signedStream, tcp: true);

    private void Run(string family, bool signedStream, bool tcp)
    {
        var f = TypeFamily.ByName(family);
        var ingest = TypeFamily.Ingest.Contains(f);
        var settings = DbspNetSettings.Current;
        var count = Count(settings.RandomPrograms, tcp);
        var baseSeed = settings.RandomSeed ?? RandomProgramTests.PrSeed;
        var coverage = new Coverage();
        var failures = new ConcurrentBag<(long Seed, string Message)>();
        var sw = Stopwatch.StartNew();
        var quarantine = ingest && DbspNet.Sql.Compiler.IngestErrorPolicyMode.Current == DbspNet.Sql.Compiler.IngestErrorPolicy.Quarantine;
        RandomProgram Program(long seed) => RandomProgram.Generate(f, seed, signedStream, ingest, quarantine);

        // Each cluster has a dozen threads, which mostly wait for each other.
        Parallel.For(0, count, new ParallelOptions { MaxDegreeOfParallelism = Math.Max(1, Environment.ProcessorCount / 2) }, i =>
        {
            var seed = baseSeed + i;
            var cluster = Cluster(seed, family, tcp, i);
            InMemoryNetwork? network = null;
            TcpNetwork? connections = null;
            var run = cluster with
            {
                Network = () => network = cluster.Network(),
                Tcp = cluster.Tcp is { } make ? () => connections = make() : null,
            };
            try
            {
                var o = ProgramOracle.Run(Program(seed), cluster.Placement.Workers, cluster: run);
                coverage.Record(o);
                coverage.Add($"groups: {cluster.Placement.Groups}");
                coverage.Add("control over TCP", cluster.ControlOverTcp ? 1 : 0);
                coverage.Add("frames through a file", (int)(network?.Spilled ?? 0));
                coverage.Add("sends that met a full link", (int)((network?.Blocked ?? 0) + (connections?.Waits ?? 0)));
                coverage.Add("messages over TCP", (int)(connections?.Messages ?? 0));
                if (network is { Faults: not null, Met: var met })
                {
                    coverage.Add("messages held back", (int)met.HeldBack);
                    coverage.Add("copies in their tick", (int)met.Duplicates);
                    coverage.Add("copies after their tick", (int)met.FinishedTick);
                    coverage.Add("messages lost", (int)network.Lost);
                    coverage.Add("crashes", (int)network.Crashes);
                    coverage.Add("clusters that started again", network.NextIncarnation() > 2 ? 1 : 0);
                }

                if (o.Diverged)
                {
                    failures.Add((seed, o.Divergence!));
                }
            }
            catch (Exception ex)
            {
                failures.Add((seed, $"the program did not run: {ex.GetType().Name}: {ex.Message}\n{ex.StackTrace}"));
            }
        });

        output.WriteLine($"{family} (signed: {signedStream}, cluster{(tcp ? " over TCP" : "")}): {count} programs from seed {baseSeed} in {sw.Elapsed.TotalSeconds:F1} s");
        output.WriteLine(coverage.ToString());
        if (failures.IsEmpty)
        {
            return;
        }

        var (first, message) = failures.OrderBy(x => x.Seed).First();
        var failing = Cluster(first, family, tcp, first - baseSeed);
        var shrunk = ProgramOracle.Shrink(Program(first), p => ProgramOracle.Run(p, failing.Placement.Workers, cluster: failing).Diverged);
        var (replaySeed, replayPrograms) = Replay(first, baseSeed, family, tcp);
        Assert.Fail(
            $"random program seed {first} ({family}, signed: {signedStream}, groups {failing.Placement}{(failing.ControlOverTcp ? ", control over TCP" : "")}) diverged; "
            + $"{failures.Count} of {count} programs failed (seeds {string.Join(", ", failures.Select(x => x.Seed).Order().Take(10))}).\n"
            + $"Replay: DBSPNET_RANDOM_SEED={replaySeed} DBSPNET_RANDOM_PROGRAMS={replayPrograms} dotnet test tests/DbspNet.Tests "
            + $"--filter \"FullyQualifiedName~{(tcp ? nameof(AClusterOverTcpEqualsTheSerialProgram) : nameof(AClusterEqualsTheSerialProgram))}\"\n"
            + message + "\nShrunk program:\n" + shrunk.Describe());
    }

    private static int Count(int? programs, bool tcp)
    {
        var count = programs is { } n ? Math.Max(1, n / 4) : PrPrograms;
        return tcp ? Math.Min((count + 2) / 3, MostOverTcp) : count;
    }

    // What runs a seed again in the same cluster: alone, or if its place in the run decides how it reaches its control side, with all before it.
    private static (long Seed, int Programs) Replay(long seed, long baseSeed, string family, bool tcp) =>
        Cluster(seed, family, tcp).ControlOverTcp == Cluster(seed, family, tcp, seed - baseSeed).ControlOverTcp ? (seed, 1) : (baseSeed, checked((int)(4 * (seed - baseSeed + 1))));

    [Fact]
    public void AReplay_RunsTheSameCluster()
    {
        Assert.Equal((1050, 1), Replay(1050, 1000, "int", tcp: false));
        Assert.Equal((1151, 1), Replay(1151, 1000, "int", tcp: false)); // direct calls either way
        var (seed, programs) = Replay(1150, 1000, "int", tcp: false);
        Assert.Equal((1000, 151), (seed, Count(programs, tcp: false)));
        Assert.Equal((1098, 1), Replay(1098, 1000, "int", tcp: true)); // those have no more than the limit
    }

    /// <summary>The seeds reach what they should: every number of groups, uneven ones, both orders, both networks, links that are bounded and
    /// not, and groups with room, with little and with none.</summary>
    [Fact]
    public void TheSeeds_ReachEveryKindOfPlacement()
    {
        var clusters = Enumerable.Range(0, 200).Select(i => Cluster(RandomProgramTests.PrSeed + i, "int")).ToList();
        Assert.Equal([1, 2, 3, 4], clusters.Select(c => c.Placement.Groups).Distinct().Order());
        Assert.Contains(clusters, c => c.Placement is { Groups: 2, Workers: 4 } p && p.WorkersOf(0).Length != 2);
        Assert.Contains(clusters, c => c.Placement.WorkersOf(0) is [1, ..]);
        Assert.InRange(clusters.Count(c => c.Order is not null), 60, 140);
        Assert.InRange(clusters.Count(c => c.Network().Faults is not null), 60, 140);
        Assert.InRange(clusters.Count(c => c.Network().Faults?.Lost > 0), 8, 40);
        Assert.InRange(clusters.Count(c => c.Network().Faults?.Fatal > 0), 8, 40);
        Assert.InRange(clusters.Count(c => c.Network().Capacity is not null), 60, 140);
        Assert.InRange(clusters.Count(c => c.Inbox is 0), 25, 75);
        Assert.Contains(clusters, c => c.ControlOverTcp && c.Network().Faults?.Lost > 0);
        Assert.Contains(clusters, c => c.ControlOverTcp && c.Network().Faults?.Fatal > 0);
        Assert.InRange(clusters.Count(c => c.Inbox is > 0), 60, 140);
    }

    // The number of the run is only for the limit on ports.
    private static ClusterRun Cluster(long seed, string family, bool tcp = false, long number = 0)
    {
        var workers = RandomProgramTests.Workers(seed);
        var mixed = unchecked((int)(family.Aggregate(seed * 31, static (h, c) => (h * 31) + c) >> 3)); // the same in every process
        var rng = new Random(mixed);
        var of = Enumerable.Range(0, workers).Select(_ => rng.Next(workers)).ToArray();
        var groups = Enumerable.Range(0, workers).GroupBy(w => of[w]).Select(g => g.ToArray()).ToArray();
        rng.Shuffle(groups);
        var order = rng.Next(2) == 0 ? null : new Func<long, int, int, int[]>((tick, exchange, worker) =>
        {
            var sources = Enumerable.Range(0, workers).ToArray();
            new Random(unchecked(mixed + ((int)tick * 7919) + (exchange * 104_729) + worker)).Shuffle(sources);
            return sources;
        });
        var faulty = rng.Next(2) == 0;

        // In half of those a message is lost or ends its sender, if one is hit: about one cluster in eight fails, and starts again.
        var fails = rng.Next(4);
        var faults = new NetworkFaults(mixed, Delayed: 30, Copied: 25) { Lost = fails == 0 ? 30 : 0, Fatal = fails == 1 ? 30 : 0 };
        int? capacity = rng.Next(2) == 0 ? 1 + rng.Next(6) : null;
        long? inbox = rng.Next(4) switch { 0 => 0, 1 => 256, 2 => 4096, _ => null };
        return new ClusterRun(
            new ClusterPlacement(groups), order, () => new InMemoryNetwork(groups.Length, faulty && !tcp ? faults : null) { Capacity = capacity }, inbox)
        {
            Tcp = tcp ? () => new TcpNetwork(groups.Length) { Tight = faulty } : null,
            ControlOverTcp = seed % 2 == 0 && number < MostOverTcp,
        };
    }
}
