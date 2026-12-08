// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Concurrent;
using System.Diagnostics;
using DbspNet.Core.Configuration;
using Xunit.Abstractions;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>
/// The random-program oracles (docs/design-robustness.md, Phase 1): for every type family, random
/// programs over the family's tables, driven by random insert/delete/update streams, must agree
/// incremental ≡ batch and W=1 ≡ W=N after every tick (<see cref="ProgramOracle"/>).
/// <para>
/// PR CI runs a fixed-seed subset (<see cref="PrPrograms"/> programs per family and stream mode,
/// from seed <see cref="PrSeed"/>). The nightly sets <c>DBSPNET_RANDOM_PROGRAMS</c> (thousands) and
/// <c>DBSPNET_RANDOM_SEED</c> (a new seed each night). Program i has seed base + i, and a failure
/// prints the failing program's seed, its SQL and its (shrunk) change stream; setting
/// <c>DBSPNET_RANDOM_SEED</c> to that seed with <c>DBSPNET_RANDOM_PROGRAMS=1</c> replays it.
/// </para>
/// </summary>
[Trait("Category", "RandomPrograms")]
public sealed class RandomProgramTests(ITestOutputHelper output)
{
    internal const int PrPrograms = 30;
    internal const long PrSeed = 20261208;

    public static TheoryData<string, bool> Families()
    {
        var data = new TheoryData<string, bool>();
        foreach (var f in TypeFamily.All)
        {
            data.Add(f.Name, false);
            data.Add(f.Name, true);
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Families))]
    public void IncrementalEqualsBatch_AndSerialEqualsParallel(string family, bool signedStream)
    {
        var f = TypeFamily.ByName(family);
        var settings = DbspNetSettings.Current;
        var count = settings.RandomPrograms ?? PrPrograms;
        var baseSeed = settings.RandomSeed ?? PrSeed;
        var coverage = new Coverage();
        var failures = new ConcurrentBag<(long Seed, string Message)>();
        var sw = Stopwatch.StartNew();

        Parallel.For(0, count, new ParallelOptions { MaxDegreeOfParallelism = Parallelism(settings) }, i =>
        {
            var seed = baseSeed + i;
            var program = RandomProgram.Generate(f, seed, signedStream);
            var workers = Workers(seed);
            try
            {
                var o = ProgramOracle.Run(program, workers);
                coverage.Record(o);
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

        output.WriteLine($"{family} ({(signedStream ? "signed" : "well-formed")}): {count} programs from seed {baseSeed} in {sw.Elapsed.TotalSeconds:F1} s");
        output.WriteLine(coverage.ToString());
        if (failures.IsEmpty)
        {
            return;
        }

        var (firstSeed, firstMessage) = failures.OrderBy(x => x.Seed).First();
        var failing = RandomProgram.Generate(f, firstSeed, signedStream);
        var shrunk = ProgramOracle.Shrink(failing, Workers(firstSeed));
        string shrunkMessage;
        try
        {
            shrunkMessage = ProgramOracle.Run(shrunk, Workers(firstSeed)).Divergence ?? firstMessage;
        }
        catch (Exception ex)
        {
            shrunkMessage = ex.ToString();
        }

        Assert.Fail(
            $"random program seed {firstSeed} ({family}, {(signedStream ? "signed" : "well-formed")} stream, W={Workers(firstSeed)}) diverged; "
            + $"{failures.Count} of {count} programs failed (seeds {string.Join(", ", failures.Select(x => x.Seed).Order().Take(10))}).\n"
            + $"Replay: DBSPNET_RANDOM_SEED={firstSeed} DBSPNET_RANDOM_PROGRAMS=1 dotnet test tests/DbspNet.Tests "
            + $"--filter \"FullyQualifiedName~{nameof(RandomProgramTests)}\"\n"
            + shrunkMessage + "\n"
            + "Shrunk program:\n" + shrunk.Describe());
    }

    public static TheoryData<string> FamilyNames()
    {
        var data = new TheoryData<string>();
        foreach (var f in TypeFamily.All)
        {
            data.Add(f.Name);
        }

        return data;
    }

    /// <summary>
    /// Serial runner ≡ parallel runner (<see cref="RunnerOracle"/>): the same well-formed program
    /// through <c>ProgramRunner</c> over the serial and the parallel compile, with Arrow inputs and
    /// incremental sinks. A quarter as many programs as the engine oracles: each runs two runners.
    /// </summary>
    [Theory]
    [MemberData(nameof(FamilyNames))]
    public async Task SerialRunnerEqualsParallelRunner(string family)
    {
        var f = TypeFamily.ByName(family);
        var settings = DbspNetSettings.Current;
        var count = Math.Max(1, (settings.RandomPrograms ?? PrPrograms * 4) / 4);
        var baseSeed = settings.RandomSeed ?? PrSeed;
        var coverage = new Coverage();
        var failures = new ConcurrentBag<(long Seed, string Message)>();
        var sw = Stopwatch.StartNew();

        await Parallel.ForAsync(0, count, new ParallelOptions { MaxDegreeOfParallelism = Parallelism(settings) }, async (i, _) =>
        {
            var seed = baseSeed + i;
            var program = RandomProgram.Generate(f, seed, signed: false);
            try
            {
                var o = await RunnerOracle.RunAsync(program, Workers(seed));
                coverage.Record(o);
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

        output.WriteLine($"{family} (runners): {count} programs from seed {baseSeed} in {sw.Elapsed.TotalSeconds:F1} s");
        output.WriteLine(coverage.ToString());
        if (failures.IsEmpty)
        {
            return;
        }

        var (firstSeed, firstMessage) = failures.OrderBy(x => x.Seed).First();
        Assert.Fail(
            $"random program seed {firstSeed} ({family}, well-formed stream, runners, W={Workers(firstSeed)}) diverged; "
            + $"{failures.Count} of {count} programs failed (seeds {string.Join(", ", failures.Select(x => x.Seed).Order().Take(10))}).\n"
            + $"Replay: DBSPNET_RANDOM_SEED={firstSeed} DBSPNET_RANDOM_PROGRAMS=4 dotnet test tests/DbspNet.Tests "
            + $"--filter \"FullyQualifiedName~{nameof(RandomProgramTests)}.{nameof(SerialRunnerEqualsParallelRunner)}\"\n"
            + firstMessage + "\n"
            + "Program:\n" + RandomProgram.Generate(f, firstSeed, signed: false).Describe());
    }

    /// <summary>Programs run at once: every core in a sized (nightly) run, which has the runner to
    /// itself; half of them in the PR subset, which shares the runner with the rest of the suite.</summary>
    private static int Parallelism(DbspNetSettings settings) =>
        settings.RandomPrograms is null ? Math.Max(1, Environment.ProcessorCount / 2) : Environment.ProcessorCount;

    /// <summary>The worker count of program <paramref name="seed"/>'s parallel engines: 2, 3 or 4.</summary>
    internal static int Workers(long seed) => 2 + (int)(seed % 3);
}
