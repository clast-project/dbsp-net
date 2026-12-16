// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Concurrent;
using System.Diagnostics;
using DbspNet.Core.Configuration;
using DbspNet.Sql.Compiler;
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

    public static TheoryData<string, bool> IngestFamilies()
    {
        var data = new TheoryData<string, bool>();
        foreach (var f in TypeFamily.Ingest)
        {
            data.Add(f.Name, false);
            data.Add(f.Name, true);
        }

        return data;
    }

    /// <summary>
    /// The gate's ingest family under DBSPNET_INGEST_ERRORS=reject (docs/design-data-errors.md): the
    /// engine oracle over streams whose pushes go as Arrow batches or <c>object?[]</c> rows, a quarter
    /// of them carrying one row error (a cell of the wrong CLR type, invalid UTF-8, a DECIMAL past its
    /// precision, a date, timestamp or time out of range, a NULL in a NOT NULL column, an append_only
    /// delete) or one batch error (a column of the wrong Arrow type or DECIMAL scale). Every engine, on
    /// both compile paths, must reject each such push with its code and keep its state, and the rest
    /// must equal the batch oracle; never another exception.
    /// </summary>
    [Theory]
    [MemberData(nameof(IngestFamilies))]
    public void IngestErrors_AreRejectedCleanly_ByEveryEngine(string family, bool signedStream) =>
        RunEngineOracle(family, signedStream, chaos: false, nameof(IngestErrors_AreRejectedCleanly_ByEveryEngine), ingest: true,
            policy: IngestErrorPolicy.Reject);

    /// <summary>
    /// The same streams under quarantine, the default (docs/design-data-errors.md): every engine, on
    /// both compile paths, pushes a faulted push's good rows (equal to the batch oracle over the good
    /// rows only) and logs its bad row in error_view (the planted code, weight and position, the same
    /// in every engine), and still rejects a batch error with its code.
    /// </summary>
    [Theory]
    [MemberData(nameof(IngestFamilies))]
    public void IngestErrors_AreQuarantined_ByEveryEngine(string family, bool signedStream) =>
        RunEngineOracle(family, signedStream, chaos: false, nameof(IngestErrors_AreQuarantined_ByEveryEngine), ingest: true,
            policy: IngestErrorPolicy.Quarantine);

    /// <summary>
    /// A well-formed ingest-family stream stays well-formed under quarantine: applying what quarantine
    /// applies of each push (all of a good one, all but the bad row of one with a row error, nothing
    /// of a batch error or the generator's own violations) never takes a row's weight below zero. The
    /// generator's bookkeeping must undo only the bad row of a quarantined push, not all of it.
    /// </summary>
    [Fact]
    public void IngestStreams_StayWellFormed_UnderQuarantine()
    {
        var negative = new List<string>();
        foreach (var f in TypeFamily.Ingest)
        {
            for (var i = 0; i < 1000; i++)
            {
                var program = RandomProgram.Generate(f, PrSeed + i, signed: false, ingest: true, quarantine: true);
                var weights = new Dictionary<string, long>(StringComparer.Ordinal);
                foreach (var push in program.Ticks.SelectMany(t => t))
                {
                    var applied = !push.Violates ? push.Changes
                        : push.Fault is { } fault && IngestErrors.KindOf(fault.Code) == IngestErrorKind.Row
                            ? push.Changes.Where(c => !ReferenceEquals(c.Row, fault.Row))
                            : [];
                    foreach (var (row, w) in applied)
                    {
                        var key = push.Table + "|" + Cells.RowKey(row);
                        if ((weights[key] = weights.GetValueOrDefault(key) + w) < 0)
                        {
                            negative.Add($"{f.Name} seed {PrSeed + i}: {key}");
                        }
                    }
                }
            }
        }

        Assert.Empty(negative);
    }

    /// <summary>
    /// The PR seed's ingest-family streams plant every ingest error the gate covers, on each delivery
    /// it applies to: a generator change that stops planting one fails here, not silently.
    /// </summary>
    [Fact]
    public void IngestErrors_ThePrSeedPlantsEveryCode()
    {
        var planted = new HashSet<(IngestErrorCode Code, bool Arrow)>();
        foreach (var f in TypeFamily.Ingest)
        {
            foreach (var signed in new[] { false, true })
            {
                for (var i = 0; i < PrPrograms; i++)
                {
                    foreach (var push in RandomProgram.Generate(f, PrSeed + i, signed, ingest: true).Ticks.SelectMany(t => t))
                    {
                        if (push.Expected is { } code)
                        {
                            planted.Add((code, push.Arrow));
                        }
                    }
                }
            }
        }

        IngestErrorCode[] both =
        [
            IngestErrorCode.InvalidUtf8, IngestErrorCode.NullInNotNull, IngestErrorCode.AppendOnlyDelete,
            IngestErrorCode.DecimalPrecision, IngestErrorCode.DateOutOfRange, IngestErrorCode.TimestampOutOfRange,
            IngestErrorCode.TimeOutOfRange,
        ];
        var expected = both.SelectMany(c => new[] { (c, true), (c, false) })
            .Concat([(IngestErrorCode.ArrowType, true), (IngestErrorCode.DecimalScale, true)])
            .Concat([(IngestErrorCode.WrongType, false), (IngestErrorCode.MalformedDecimal, false)]);
        Assert.Empty(expected.Where(e => !planted.Contains(e)).Select(e => $"{IngestErrors.Name(e.Item1)} ({(e.Item2 ? "Arrow" : "object?[]")})"));
    }

    public static TheoryData<string> WeightFamilies()
    {
        var data = new TheoryData<string>();
        foreach (var f in TypeFamily.All)
        {
            data.Add(f.Name);
        }

        return data;
    }

    /// <summary>
    /// The weight-arithmetic gate (#49, docs/design-data-errors.md): signed programs whose pushes carry
    /// heavy rows (<see cref="WeightOrder"/>), so a delta's partial sums cross ±2^63 in some row orders
    /// and not in others. Each program runs in its generated order and in <see cref="WeightOrder.Orders"/>
    /// more (each push's rows reversed, then shuffled). In every order every engine, on both compile
    /// paths, must equal the batch oracle (or raise one recognized data error with it at the same
    /// tick), and every order must end the same way: the same rows after every tick, or the same
    /// error at the same tick. A quarter as many programs as the plain oracle nightly; the PR subset in CI.
    /// </summary>
    [Theory]
    [MemberData(nameof(WeightFamilies))]
    public void WeightArithmetic_DoesNotDependOnRowOrder(string family)
    {
        var f = TypeFamily.ByName(family);
        var settings = DbspNetSettings.Current;
        var count = settings.RandomPrograms is { } n ? Math.Max(1, n / 4) : PrPrograms;
        var baseSeed = settings.RandomSeed ?? PrSeed;
        var failures = new ConcurrentBag<(long Seed, string Message)>();
        int values = 0, errors = 0, held = 0, shard = 0, atRead = 0, oracleOnly = 0, retiredTicks = 0, crossing = 0, positional = 0;
        var sw = Stopwatch.StartNew();

        Parallel.For(0, count, new ParallelOptions { MaxDegreeOfParallelism = Parallelism(settings) }, i =>
        {
            var seed = baseSeed + i;
            var workers = Workers(seed);
            try
            {
                var generated = RandomProgram.Generate(f, seed, signed: true);
                if (WeightOrder.Positional(generated) || WeightOrder.SumsFloats(generated))
                {
                    Interlocked.Increment(ref positional);
                }

                var program = WeightOrder.Heavy(generated);
                Interlocked.Add(ref crossing, program.Ticks.SelectMany(t => t).Count(WeightOrder.Crosses));
                var first = ProgramOracle.Run(program, workers, heldWeights: true);
                if (first.Diverged)
                {
                    failures.Add((seed, "generated order: " + first.Divergence));
                    return;
                }

                if (first.AgreedError is null)
                {
                    Interlocked.Increment(ref values);
                }
                else
                {
                    Interlocked.Increment(ref first.HeldOverflow ? ref held : ref first.ShardOverflow ? ref shard : ref errors);
                }

                Interlocked.Add(ref oracleOnly, first.OracleOverflowTicks);
                Interlocked.Add(ref retiredTicks, first.RetiredTicks);
                if (first.ReadOverflow)
                {
                    Interlocked.Increment(ref atRead);
                }

                for (var v = 0; v < WeightOrder.Orders; v++)
                {
                    var o = ProgramOracle.Run(WeightOrder.Reorder(program, v), workers, heldWeights: true);
                    if (o.Diverged)
                    {
                        failures.Add((seed, $"order {v}: {o.Divergence}"));
                        return;
                    }

                    if (!o.Digest.SequenceEqual(first.Digest))
                    {
                        var at = first.Digest.Zip(o.Digest).TakeWhile(p => p.First == p.Second).Count();
                        failures.Add((seed, $"order {v} ends differently from the generated order:\n"
                            + $"    generated: {first.Digest.ElementAtOrDefault(at) ?? "(ends)"}\n"
                            + $"    order {v}:   {o.Digest.ElementAtOrDefault(at) ?? "(ends)"}\n"
                            + "Program:\n" + program.Describe()));
                        return;
                    }
                }
            }
            catch (Exception ex)
            {
                failures.Add((seed, $"the program did not run: {ex.GetType().Name}: {ex.Message}\n{ex.StackTrace}"));
            }
        });

        output.WriteLine($"{family} (signed, heavy weights, {WeightOrder.Orders + 1} orders): {count} programs from seed {baseSeed} in {sw.Elapsed.TotalSeconds:F1} s");
        output.WriteLine($"  ended in values: {values}, in one agreed error: {errors}, in a held weight's overflow (no SQL value overflows): {held}, in a shard's part's overflow (parallel only): {shard}; "
            + $"parallel program raised at the view read: {atRead}; ticks only the oracle overflowed (on a weight it alone forms): {oracleOnly}; ticks some engines overflowed on a weight they hold (retired): {retiredTicks}; pushes whose partial sums cross ±2^63: {crossing}; "
            + $"programs reading row positions or summing doubles (no heavy rows): {positional}");
        if (failures.IsEmpty)
        {
            // The gate must keep reaching both outcomes, and deltas that cross: asked of a run as large
            // as PR CI's, not of a replay (one program ends in a value or an error, not both).
            Assert.True(count < PrPrograms || (values > 0 && errors > 0 && crossing > 0), $"{family}: values {values}, errors {errors}, crossing pushes {crossing}");
            return;
        }

        var (firstSeed, firstMessage) = failures.OrderBy(x => x.Seed).First();
        Assert.Fail(
            $"random program seed {firstSeed} ({family}, signed heavy-weight stream, W={Workers(firstSeed)}) depends on row order or diverged; "
            + $"{failures.Count} of {count} programs failed (seeds {string.Join(", ", failures.Select(x => x.Seed).Order().Take(10))}).\n"
            + $"Replay: DBSPNET_RANDOM_SEED={firstSeed} DBSPNET_RANDOM_PROGRAMS=4 dotnet test tests/DbspNet.Tests "
            + $"--filter \"FullyQualifiedName~{nameof(RandomProgramTests)}.{nameof(WeightArithmetic_DoesNotDependOnRowOrder)}\"\n"
            + firstMessage);
    }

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

    private void RunEngineOracle(
        string family, bool signedStream, bool chaos, string testName, bool ingest = false, IngestErrorPolicy? policy = null)
    {
        var f = TypeFamily.ByName(family);
        // The stream's bookkeeping follows what the policy applies of a faulted push.
        var quarantine = ingest && (policy ?? IngestErrorPolicyMode.Current) == IngestErrorPolicy.Quarantine;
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
            var program = RandomProgram.Generate(f, seed, signedStream, ingest, quarantine);
            var workers = Workers(seed);
            try
            {
                if (policy is { } p)
                {
                    IngestErrorPolicyMode.Current = p;
                }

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
        if (policy is { } shrinkPolicy)
        {
            IngestErrorPolicyMode.Current = shrinkPolicy;
        }

        var failing = RandomProgram.Generate(f, firstSeed, signedStream, ingest, quarantine);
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
