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
    public void IncrementalEqualsBatch_AndSerialEqualsParallel(string family, bool signedStream) =>
        RunEngineOracle(family, signedStream, chaos: false, nameof(IncrementalEqualsBatch_AndSerialEqualsParallel));

    public static TheoryData<string, bool> EdgeFamilies()
    {
        var data = new TheoryData<string, bool>();
        foreach (var f in TypeFamily.Edge)
        {
            data.Add(f.Name, false);
            data.Add(f.Name, true);
        }

        return data;
    }

    /// <summary>
    /// The data-error gate (docs/design-data-errors.md): programs over boundary values and the
    /// expressions that raise on them (<see cref="TypeFamily.Edge"/>), each under both dialects,
    /// through the same engine oracle. Every program ends in values equal to the batch oracle's
    /// (a NULL included, where TRY_CAST, SAFE_CAST or DIV_NULL gives one), or in one recognized
    /// data error raised by every engine at the same tick; never another exception, and never a
    /// value out of its type's range (<see cref="ProgramOracle.OutOfRange"/>).
    /// </summary>
    [Theory]
    [MemberData(nameof(EdgeFamilies))]
    public void DataErrors_EndInAValueOrOneCleanError(string family, bool signedStream) =>
        RunEngineOracle(family, signedStream, chaos: false, nameof(DataErrors_EndInAValueOrOneCleanError));

    /// <summary>
    /// Checkpoint chaos (<see cref="ChaosPlan"/>): the serial and the parallel program, each
    /// checkpointed after one or two ticks the seed picks (in the run or the stream layout), then
    /// restored into a fresh compile, or for the parallel program re-sharded to another W, must match
    /// the uninterrupted serial program tick for tick. A quarter as many programs as the plain oracle
    /// (half of its PR subset).
    /// </summary>
    [Theory]
    [MemberData(nameof(Families))]
    public void CheckpointChaos_MatchesAnUninterruptedRun(string family, bool signedStream) =>
        RunEngineOracle(family, signedStream, chaos: true, nameof(CheckpointChaos_MatchesAnUninterruptedRun));

    private void RunEngineOracle(string family, bool signedStream, bool chaos, string testName)
    {
        var f = TypeFamily.ByName(family);
        var settings = DbspNetSettings.Current;
        var count = chaos
            ? settings.RandomPrograms is { } n ? Math.Max(1, n / 4) : PrPrograms / 2
            : settings.RandomPrograms ?? PrPrograms;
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
                var plan = chaos ? ChaosPlan.ForEngines(program, workers) : null;
                var o = ProgramOracle.Run(program, workers, plan);
                coverage.Record(o);
                if (plan is not null)
                {
                    coverage.Record(plan);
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

        var what = (signedStream ? "signed" : "well-formed") + (chaos ? ", checkpoint chaos" : "");
        output.WriteLine($"{family} ({what}): {count} programs from seed {baseSeed} in {sw.Elapsed.TotalSeconds:F1} s");
        output.WriteLine(coverage.ToString());
        if (failures.IsEmpty)
        {
            return;
        }

        var (firstSeed, firstMessage) = failures.OrderBy(x => x.Seed).First();
        var failing = RandomProgram.Generate(f, firstSeed, signedStream);
        var failingPlan = chaos ? ChaosPlan.ForEngines(failing, Workers(firstSeed)) : null;
        var shrunk = ProgramOracle.Shrink(failing, Workers(firstSeed), failingPlan);
        string shrunkMessage;
        try
        {
            shrunkMessage = ProgramOracle.Run(shrunk, Workers(firstSeed), failingPlan).Divergence ?? firstMessage;
        }
        catch (Exception ex)
        {
            shrunkMessage = ex.ToString();
        }

        Assert.Fail(
            $"random program seed {firstSeed} ({family}, {what} stream, W={Workers(firstSeed)}) diverged; "
            + $"{failures.Count} of {count} programs failed (seeds {string.Join(", ", failures.Select(x => x.Seed).Order().Take(10))}).\n"
            + (failingPlan is null ? "" : $"Chaos plan: {failingPlan}\n")
            + $"Replay: DBSPNET_RANDOM_SEED={firstSeed} DBSPNET_RANDOM_PROGRAMS=1 dotnet test tests/DbspNet.Tests "
            + $"--filter \"FullyQualifiedName~{nameof(RandomProgramTests)}.{testName}\"\n"
            + shrunkMessage + "\n"
            + "Shrunk program:\n" + shrunk.Describe());
    }

    /// <summary>
    /// The reference oracle (<see cref="DuckDbReference"/>): every view of the program, evaluated by the
    /// batch oracle over the final tables, must equal DuckDB's result over the same rows, except views
    /// that a listed dialect difference covers. Signed programs whose final tables hold a negative
    /// weight are skipped (a bag has no negative multiplicity). As many programs as the plain oracle.
    /// </summary>
    [Theory]
    [MemberData(nameof(Families))]
    public void BatchOracleEqualsDuckDb(string family, bool signedStream)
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
            try
            {
                var o = DuckDbReference.Run(program);
                coverage.Record(o);
                if (o.Diverged)
                {
                    failures.Add((seed, o.Divergence!));
                }
            }
            catch (Exception ex)
            {
                failures.Add((seed, $"the comparison did not run: {ex.GetType().Name}: {ex.Message}\n{ex.StackTrace}"));
            }
        });

        var what = signedStream ? "signed" : "well-formed";
        output.WriteLine($"{family} ({what}, DuckDB): {count} programs from seed {baseSeed} in {sw.Elapsed.TotalSeconds:F1} s");
        output.WriteLine(coverage.ToString());
        if (failures.IsEmpty)
        {
            return;
        }

        var (firstSeed, firstMessage) = failures.OrderBy(x => x.Seed).First();
        var failing = RandomProgram.Generate(f, firstSeed, signedStream);
        var shrunk = ProgramOracle.Shrink(failing, p => DuckDbReference.Run(p).Diverged);
        string shrunkMessage;
        try
        {
            shrunkMessage = DuckDbReference.Run(shrunk).Divergence ?? firstMessage;
        }
        catch (Exception ex)
        {
            shrunkMessage = ex.ToString();
        }

        Assert.Fail(
            $"random program seed {firstSeed} ({family}, {what} stream) differs from DuckDB; "
            + $"{failures.Count} of {count} programs failed (seeds {string.Join(", ", failures.Select(x => x.Seed).Order().Take(10))}).\n"
            + $"Replay: DBSPNET_RANDOM_SEED={firstSeed} DBSPNET_RANDOM_PROGRAMS=1 dotnet test tests/DbspNet.Tests "
            + $"--filter \"FullyQualifiedName~{nameof(RandomProgramTests)}.{nameof(BatchOracleEqualsDuckDb)}\"\n"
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
    public Task SerialRunnerEqualsParallelRunner(string family) =>
        RunRunnerOracle(family, chaos: false, nameof(SerialRunnerEqualsParallelRunner));

    /// <summary>
    /// Checkpoint chaos through <c>ProgramRunner</c> with a checkpoint store: a serial and a parallel
    /// runner, each under a seeded checkpoint policy, crash after one or two batches (after the commit,
    /// or between the output write and the commit) and restart from their store as a fresh process
    /// (the parallel one possibly re-sharded), and must match the uninterrupted serial runner. An
    /// eighth as many programs as the engine oracles (half of the runner oracle's PR subset).
    /// </summary>
    [Theory]
    [MemberData(nameof(FamilyNames))]
    public Task CheckpointChaos_RunnersMatchAnUninterruptedRun(string family) =>
        RunRunnerOracle(family, chaos: true, nameof(CheckpointChaos_RunnersMatchAnUninterruptedRun));

    private async Task RunRunnerOracle(string family, bool chaos, string testName)
    {
        var f = TypeFamily.ByName(family);
        var settings = DbspNetSettings.Current;
        var count = chaos
            ? settings.RandomPrograms is { } n ? Math.Max(1, n / 8) : PrPrograms / 2
            : Math.Max(1, (settings.RandomPrograms ?? PrPrograms * 4) / 4);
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
                var o = await RunnerOracle.RunAsync(program, Workers(seed), chaos);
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

        output.WriteLine($"{family} (runners{(chaos ? ", checkpoint chaos" : "")}): {count} programs from seed {baseSeed} in {sw.Elapsed.TotalSeconds:F1} s");
        output.WriteLine(coverage.ToString());
        if (failures.IsEmpty)
        {
            return;
        }

        var (firstSeed, firstMessage) = failures.OrderBy(x => x.Seed).First();
        var replayCount = chaos ? 8 : 4;
        Assert.Fail(
            $"random program seed {firstSeed} ({family}, well-formed stream, runners{(chaos ? ", checkpoint chaos" : "")}, W={Workers(firstSeed)}) diverged; "
            + $"{failures.Count} of {count} programs failed (seeds {string.Join(", ", failures.Select(x => x.Seed).Order().Take(10))}).\n"
            + $"Replay: DBSPNET_RANDOM_SEED={firstSeed} DBSPNET_RANDOM_PROGRAMS={replayCount} dotnet test tests/DbspNet.Tests "
            + $"--filter \"FullyQualifiedName~{nameof(RandomProgramTests)}.{testName}\"\n"
            + (chaos ? $"Chaos plan: {RunnerOracle.PlanFor(RandomProgram.Generate(f, firstSeed, signed: false), Workers(firstSeed))}\n" : "")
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
