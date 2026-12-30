// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using DbspNet.Sql.Compiler;
using DbspNet.Core.Circuit;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.Circuit;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>What running one program found.</summary>
internal sealed record Outcome(string? Divergence, string? AgreedError, IReadOnlyList<string> Refused, int Rejections)
{
    /// <summary>Views with rows after the last tick (a check that the programs produce output at all).</summary>
    public int NonEmptyViews { get; init; }

    /// <summary>Ticks where the unoptimized plan and the engines disagreed on whether the step raised,
    /// and the optimized plan sided with the engines (an error whose evaluation order the optimizer
    /// decides, docs/design-data-errors.md).</summary>
    public int OrderDependent { get; init; }

    /// <summary>Checkpoint-chaos events carried out (checkpoint, then restore or re-shard).</summary>
    public int ChaosEvents { get; init; }

    /// <summary>The chaos plan the run used (runner oracle), or null.</summary>
    public ChaosPlan? Plan { get; init; }

    /// <summary>Each rejected push's code and delivery (<c>invalid_utf8, Arrow</c>), once per push.</summary>
    public IReadOnlyList<string> RejectedCodes { get; init; } = [];

    /// <summary>Under quarantine: each quarantined row's code and delivery, once per row; every
    /// engine's <c>error_view</c> held it.</summary>
    public IReadOnlyList<string> QuarantinedCodes { get; init; } = [];

    /// <summary>The run ended in an overflow of a weight the engines hold and SQL never forms (a
    /// projected join input): every engine raised it, the batch oracle had values (#49, held weights fit).</summary>
    public bool HeldOverflow { get; init; }

    /// <summary>An engine raised a view row's overflow when the view was read, not at the step: a
    /// parallel program sums a row's shards on read, and a view held as blocks its runs (#49).</summary>
    public bool ReadOverflow { get; init; }

    /// <summary>The run ended where only the parallel engines overflowed, at the step or reading a view:
    /// a worker's part of a view row (its shard's sum) didn't fit, though the row's total did (#49: a
    /// shard's part is a weight it holds, and must fit).</summary>
    public bool ShardOverflow { get; init; }

    /// <summary>Ticks where some engines overflowed on a weight they hold and were retired (#49).</summary>
    public int RetiredTicks { get; init; }

    /// <summary>Ticks where only the batch oracle overflowed, on a weight it forms and the engines
    /// don't (a projection or join below a filter or union that cancels it): every engine agreed on
    /// the view, and the serial program's stood for the oracle's (#49).</summary>
    public int OracleOverflowTicks { get; init; }

    /// <summary>What every engine agreed on, tick by tick: each view's rows, or the step's error at
    /// the tick that raised it. Two runs of the same program whose pushes differ only in the order of
    /// their rows must have the same (#49, <see cref="WeightOrder"/>).</summary>
    public IReadOnlyList<string> Digest { get; init; } = [];

    public bool Diverged => Divergence is not null;
}

/// <summary>
/// Runs a generated program through every engine and compares them after every tick
/// (docs/design-robustness.md, Phase 1, oracles 1 and 2):
/// <list type="bullet">
/// <item><b>incremental ≡ batch</b>: the serial program, the single-query compile and the typed compile,
/// each against <see cref="BatchOracle"/> over the same inputs;</item>
/// <item><b>W=1 ≡ W=N</b>: the parallel program at W=N against the serial program, and the parallel
/// single-query compiles (structural and typed) against their serial compiles. A parallel engine is
/// never compared only with another parallel one.</item>
/// </list>
/// Contract violations (<see cref="Push.Violates"/>) must be rejected by every engine, and a rejected
/// push must leave every engine as it was. An error in a step (a division by zero, a scalar subquery
/// of two rows) must be raised by every engine at the same tick; it ends the program. A compile that
/// refuses (typed or parallel: production falls back) is recorded in <see cref="Outcome.Refused"/>.
/// </summary>
internal static class ProgramOracle
{
    /// <param name="chaos">Checkpoint chaos (Phase 1): instead of the single-query and parallel engines,
    /// run the two checkpointed engines of the plan, each compared with the uninterrupted serial program
    /// after every tick. The plan is fixed by the caller, so a shrunk program keeps its interruptions.</param>
    /// <param name="heldWeights">#49's weight gate: an overflow every engine raises on a weight it
    /// holds and the batch oracle never forms is agreed, and a parallel program may raise a view row's
    /// overflow when the view is read rather than at the step (docs/design-data-errors.md).</param>
    /// <param name="cluster">Instead of the other engines, the parallel program in the groups of this placement, whose
    /// workers receive their sources in this order (null: ascending), compared with the serial program after every tick. Its
    /// network is made for each run, so that the same faults come again (null: a perfect one).</param>
    public static Outcome Run(
        RandomProgram program, int workers, ChaosPlan? chaos = null, bool heldWeights = false,
        (ClusterPlacement Placement, Func<long, int, int, int[]>? Order, Func<InMemoryNetwork>? Network)? cluster = null)
    {
        var engines = new List<IProgramEngine>();
        var retired = new List<IProgramEngine>(); // #49: engines that overflowed on a weight they hold
        var refused = new List<string>();
        SignedInputsMode.Enabled = program.Signed;
        try
        {
            var statements = program.Statements.ToList();

            // error_view is an output of every program engine, so its rows are compared too.
            var viewSet = new HashSet<string>(program.Views.Select(v => v.Name), StringComparer.Ordinal) { ErrorView.Name };
            var oracle = new BatchOracle(program);

            // The ingest-error policy the engines compile under (the caller's, else the default):
            // under quarantine a push's row errors go to error_view and its good rows are pushed.
            var quarantine = IngestErrorPolicyMode.Current == IngestErrorPolicy.Quarantine;
            var expectedErrors = new SortedDictionary<string, long>(StringComparer.Ordinal);
            var quarantinedCodes = new List<string>();

            var serial = new SerialProgramEngine(SqlProgram.Compile(statements, viewSet, dialect: program.Family.Dialect));
            engines.Add(serial);

            // (engine, what it must equal: null = the batch oracle)
            List<(IProgramEngine Engine, IProgramEngine? Reference)> pairs = [(serial, null)];
            if (cluster is { } c)
            {
                AddCluster(program, c.Placement, c.Order, c.Network?.Invoke(), statements, viewSet, serial, engines, pairs, refused);
            }
            else if (chaos is null)
            {
                AddOtherEngines(program, workers, statements, viewSet, serial, engines, pairs, refused);
            }
            else
            {
                // Each checkpointed engine against the uninterrupted serial program, which is itself
                // checked against the batch oracle: a parallel run is never compared only with another.
                CheckpointedSerialEngine cs;
                try
                {
                    cs = new CheckpointedSerialEngine(statements, viewSet, chaos.Serial, chaos.SkipRestoreForTest);
                }
                catch (Exception ex) when (CheckpointRefusal.IsIntervalState(ex))
                {
                    // The parallel compile with codecs builds the same operators, so it refuses too.
                    refused.Add(CheckpointRefusal.IntervalState);
                    return new Outcome(null, null, refused, 0);
                }

                engines.Add(cs);
                pairs.Add((cs, serial));
                var cp = CheckpointedParallelEngine.TryCreate(statements, viewSet, workers, chaos.Parallel, chaos.SkipRestoreForTest);
                if (cp is null)
                {
                    refused.Add("checkpointed parallel program");
                }
                else
                {
                    engines.Add(cp);
                    pairs.Add((cp, serial));
                }
            }

            var rejections = 0;
            var digest = new List<string>();
            var rejectedCodes = new List<string>();
            var nonEmpty = 0;
            var orderDependent = 0;
            var oracleOverflows = 0;
            var retiredTicks = 0;
            var readOverflow = false;
            for (var t = 0; t < program.Ticks.Count; t++)
            {
                foreach (var push in program.Ticks[t])
                {
                    // The ingest family delivers some pushes as one Arrow batch, built once for every engine.
                    var arrow = push.Arrow ? IngestFaults.Batch(push, IngestFaults.Schema(program.Family, push.Table)) : default;
                    // The push's planted error: its code (the generator's own violations are a NULL
                    // in c or a delete from append_only d), and the row it is in.
                    var code = push.Expected ?? (push.Table == "c" ? IngestErrorCode.NullInNotNull : IngestErrorCode.AppendOnlyDelete);
                    var badRow = push.Fault is { } fault ? push.Changes.Select(c => c.Row).ToList().FindIndex(x => ReferenceEquals(x, fault.Row)) : 0;
                    var quarantined = push.Violates && quarantine && IngestErrors.KindOf(code) == IngestErrorKind.Row;
                    var rejects = push.Violates && !quarantined;
                    foreach (var e in engines.Where(e => e.HasTable(push.Table)))
                    {
                        InputContractException? rejected = null;
                        try
                        {
                            if (push.Arrow)
                            {
                                e.PushArrow(push.Table, arrow.Batch, arrow.Weights);
                            }
                            else
                            {
                                e.Push(push.Table, push.Changes);
                            }
                        }
                        catch (InputContractException ex)
                        {
                            rejected = ex;
                        }

                        if (rejects && rejected is null)
                        {
                            return Diverge($"tick {t}: {e.Label} accepted a push that breaks the input contract ({push.Table})");
                        }

                        if (!rejects && rejected is not null)
                        {
                            return Diverge(quarantined
                                ? $"tick {t}: {e.Label} rejected a push to {push.Table} whose row error quarantine logs: {rejected.Message}"
                                : $"tick {t}: {e.Label} rejected a well-formed push to {push.Table}: {rejected.Message}");
                        }

                        if (push.Expected is { } expectedCode && rejected is not null && rejected.Code != expectedCode)
                        {
                            return Diverge($"tick {t}: {e.Label} rejected the push to {push.Table} with "
                                + $"{(rejected.Code is { } got ? IngestErrors.Name(got) : "no code")}, not {IngestErrors.Name(expectedCode)}: {rejected.Message}");
                        }

                        if (rejects)
                        {
                            rejections++;
                        }
                    }

                    if (push.Expected is { } planted && rejects)
                    {
                        rejectedCodes.Add($"{IngestErrors.Name(planted)} ({IngestErrors.KindOf(planted).ToString().ToLowerInvariant()} error, {(push.Arrow ? "Arrow" : "object?[]")})");
                    }

                    if (!push.Violates)
                    {
                        oracle.Push(push.Table, push.Changes);
                    }
                    else if (quarantined)
                    {
                        // The good rows only; the bad one is an error_view row at +1, whatever its weight.
                        oracle.Push(push.Table, push.Changes.Where((_, i) => i != badRow).ToList());
                        if (serial.HasTable(push.Table))
                        {
                            Cells.AddInto(expectedErrors, new SortedDictionary<string, long>(StringComparer.Ordinal)
                            {
                                [Cells.RowKey([ErrorKey(push.Table, code, push.Changes[badRow].Weight, badRow)])] = 1,
                            });
                            quarantinedCodes.Add($"{IngestErrors.Name(code)} ({(push.Arrow ? "Arrow" : "object?[]")})");
                        }
                    }
                }

                var failed = new List<(string Label, Exception Error)>();
                foreach (var e in engines)
                {
                    try
                    {
                        e.Step();
                    }
                    catch (Exception ex)
                    {
                        failed.Add((e.Label, ex));
                    }
                }

                // The batch oracle has the step's error too when it raises it evaluating any view.
                Exception? batchError = null;
                var expected = new Dictionary<string, SortedDictionary<string, long>>(StringComparer.Ordinal);
                try
                {
                    foreach (var v in oracle.Views)
                    {
                        var rows = oracle.Evaluate(v);
                        if (OutOfRange(rows, oracle.Schema(v)) is { } wrong)
                        {
                            return Diverge($"tick {t}, view {v}: the batch oracle produced {wrong}, a silently wrong value "
                                + "(docs/design-data-errors.md: it must be a data error)");
                        }

                        expected[v] = Cells.Canonical(rows);
                    }
                }
                catch (Exception ex)
                {
                    batchError = ex;
                }

                // The engines and the batch oracle disagree only on whether the step raised: the
                // optimizer may have moved a raising expression (a filter pushed below a join), so the
                // optimized plan, which the engines run, decides (BatchOracle.EvaluateOptimized). The
                // edge families only (TypeFamily.MixedErrors); the others keep the strict contract.
                if (program.Family.MixedErrors && (failed.Count == engines.Count) != (batchError is not null))
                {
                    var optimized = new Dictionary<string, SortedDictionary<string, long>>(StringComparer.Ordinal);
                    Exception? optimizedError = null;
                    try
                    {
                        foreach (var v in oracle.Views)
                        {
                            var rows = oracle.EvaluateOptimized(v);
                            if (OutOfRange(rows, oracle.Schema(v)) is { } wrong)
                            {
                                return Diverge($"tick {t}, view {v}: the batch oracle (optimized plan) produced {wrong}, a silently wrong value");
                            }

                            optimized[v] = Cells.Canonical(rows);
                        }
                    }
                    catch (Exception ex)
                    {
                        optimizedError = ex;
                    }

                    if ((optimizedError is not null) == (failed.Count == engines.Count))
                    {
                        orderDependent++;
                        batchError = optimizedError;
                        expected = optimized;
                    }
                }

                if (heldWeights)
                {
                    // #49: a parallel program sums a view row's weight across its shards when the view
                    // is read, and a view held as blocks sums a row's runs when it is read, so an
                    // overflow there raises at the read, not the step: look when an engine or the
                    // batch oracle overflowed.
                    if ((failed.Count > 0 && AllOverflow(failed.Select(f => f.Error)))
                        || (failed.Count == 0 && batchError is not null && AllOverflow([batchError])))
                    {
                        foreach (var e in engines.Where(e => !failed.Any(f => f.Label == e.Label)).ToList())
                        {
                            try
                            {
                                foreach (var v in oracle.Views)
                                {
                                    _ = e.View(v);
                                }
                            }
                            catch (Exception ex) when (AllOverflow([ex]))
                            {
                                failed.Add((e.Label, ex));
                                readOverflow = true;
                            }
                        }
                    }

                    // #49: a weight an engine holds must fit, and the engines' plans hold different
                    // weights (a projected join input, a shard's part of a view row, a view a
                    // single-query compile inlines), so an engine may overflow where another, and SQL,
                    // has a value. It is retired, which the digest records, so every row order must
                    // retire the same engines at the same tick; the others go on being checked.
                    if (failed.Count > 0 && failed.Count < engines.Count && AllOverflow(failed.Select(f => f.Error)))
                    {
                        var gone = failed.Select(f => f.Label).ToHashSet(StringComparer.Ordinal);
                        digest.Add(FormattableString.Invariant($"tick {t}: overflow in {string.Join(", ", gone.Order(StringComparer.Ordinal))}"));
                        retired.AddRange(engines.Where(e => gone.Contains(e.Label)));
                        engines.RemoveAll(e => gone.Contains(e.Label));
                        pairs = [.. pairs.Where(p => !gone.Contains(p.Engine.Label))
                            .Select(p => p.Reference is { } r && gone.Contains(r.Label) ? (p.Engine, null) : p)];
                        retiredTicks++;
                        failed.Clear();
                    }

                    // #49: the batch oracle forms weights the engines never do (it projects, or joins,
                    // before the filter or union that brings them back in range), so it alone may
                    // overflow. The engines' views then go unchecked against it, but still against
                    // each other and across row orders.
                    if (failed.Count == 0 && batchError is not null && AllOverflow([batchError]))
                    {
                        oracleOverflows++;
                        batchError = null;
                        expected = oracle.Views.ToDictionary(v => v, engines[0].View, StringComparer.Ordinal);
                    }
                }

                if (failed.Count > 0 || batchError is not null)
                {
                    // #49: a weight the engines hold (a projected join input) that SQL never forms.
                    if (heldWeights && failed.Count == engines.Count && batchError is null
                        && AllOverflow(failed.Select(f => f.Error))
                        && AgreedError([.. failed.Select(f => f.Error)], mixed: true) is { } held)
                    {
                        digest.Add(FormattableString.Invariant($"tick {t}: {AnOverflow} (a held weight)"));
                        return new Outcome(null, held, refused, rejections)
                        {
                            OrderDependent = orderDependent, Digest = digest, HeldOverflow = true, ReadOverflow = readOverflow, OracleOverflowTicks = oracleOverflows, RetiredTicks = retiredTicks,
                        };
                    }

                    if (failed.Count == engines.Count && batchError is not null
                        && AgreedError([batchError, .. failed.Select(f => f.Error)], program.Family.MixedErrors
                            || (heldWeights && AllOverflow([batchError, .. failed.Select(f => f.Error)]))) is { } agreed)
                    {
                        digest.Add(FormattableString.Invariant($"tick {t}: {(heldWeights && AllOverflow([batchError, .. failed.Select(f => f.Error)]) ? AnOverflow : agreed)}"));
                        return new Outcome(null, agreed, refused, rejections) { OrderDependent = orderDependent, Digest = digest, ReadOverflow = readOverflow, OracleOverflowTicks = oracleOverflows, RetiredTicks = retiredTicks };
                    }

                    var sb = new StringBuilder(FormattableString.Invariant($"tick {t}: the step failed in some engines only, or not with one recognized data error\n"));
                    foreach (var (label, error) in failed)
                    {
                        sb.Append(CultureInfo.InvariantCulture, $"    {label}: {Root(error).GetType().Name}: {Root(error).Message}\n");
                    }

                    sb.Append(CultureInfo.InvariantCulture, $"    batch oracle: {(batchError is null ? "ok" : Root(batchError).GetType().Name + ": " + Root(batchError).Message)}\n");
                    sb.Append(CultureInfo.InvariantCulture, $"    no error: {string.Join(", ", engines.Select(e => e.Label).Except(failed.Select(f => f.Label)))}\n");
                    var first = failed.Count > 0 ? failed[0].Error : batchError!;
                    sb.Append("    first error's stack:\n").Append(Root(first).StackTrace);
                    return Diverge(sb.ToString());
                }

                // error_view: the serial program's rows are the planted ones (table, code, weight and
                // position, read back from each row), and every other engine's equal the serial
                // program's (a single-query engine's over the tables it reads).
                var serialErrors = retired.Contains(serial) ? null : serial.Errors();
                var gotErrors = serialErrors is null ? expectedErrors : Cells.Canonical(Decode(serial.ErrorRows));
                if (!Cells.Same(expectedErrors, gotErrors))
                {
                    return Diverge($"tick {t}, error_view: serial program ≠ the planted row errors\n" + Cells.Diff(expectedErrors, gotErrors));
                }

                foreach (var e in serialErrors is null ? [] : engines.Where(e => !ReferenceEquals(e, serial)))
                {
                    var want = new SortedDictionary<string, long>(
                        serialErrors!.Where(kv => e.HasTable(ErrorTable(kv.Key))).ToDictionary(kv => kv.Key, kv => kv.Value),
                        StringComparer.Ordinal);
                    var got = e.Errors();
                    if (!Cells.Same(want, got))
                    {
                        return Diverge($"tick {t}, error_view: {e.Label} ≠ serial program\n" + Cells.Diff(want, got));
                    }
                }

                nonEmpty = expected.Values.Count(x => x.Count > 0);
                foreach (var (v, rows) in expected.OrderBy(kv => kv.Key, StringComparer.Ordinal))
                {
                    digest.Add(FormattableString.Invariant($"tick {t}, {v}: {string.Join(" ", rows.Select(kv => $"{kv.Key}x{kv.Value}"))}"));
                }

                foreach (var v in oracle.Views)
                {
                    foreach (var (engine, reference) in pairs)
                    {
                        SortedDictionary<string, long> want, got;
                        try
                        {
                            want = reference is null ? expected[v] : reference.View(v);
                            got = engine.View(v);
                        }
                        catch (Exception ex) when (heldWeights && AllOverflow([ex])
                            && (IsParallel(engine.Label) || (reference is not null && IsParallel(reference.Label))))
                        {
                            return ShardOutcome(t); // as above, raised reading the view
                        }

                        if (!Cells.Same(want, got))
                        {
                            return Diverge(
                                $"tick {t}, view {v}: {engine.Label} ≠ {(reference is null ? "batch oracle" : reference.Label)}\n"
                                + Cells.Diff(want, got));
                        }
                    }
                }
            }

            return new Outcome(null, null, refused, rejections)
            {
                NonEmptyViews = nonEmpty,
                OrderDependent = orderDependent,
                OracleOverflowTicks = oracleOverflows, RetiredTicks = retiredTicks,
                Digest = digest,
                RejectedCodes = rejectedCodes,
                QuarantinedCodes = quarantinedCodes,
                ChaosEvents = engines.OfType<CheckpointedSerialEngine>().Sum(e => e.Executed)
                    + engines.OfType<CheckpointedParallelEngine>().Sum(e => e.Executed),
            };

            Outcome Diverge(string message) => new(message, null, refused, rejections);

            Outcome ShardOutcome(int t)
            {
                const string error = "OverflowException: a shard's part of a view row";
                digest.Add(FormattableString.Invariant($"tick {t}: {error}"));
                return new Outcome(null, error, refused, rejections)
                {
                    OrderDependent = orderDependent, Digest = digest, ShardOverflow = true, OracleOverflowTicks = oracleOverflows, RetiredTicks = retiredTicks,
                };
            }
        }
        finally
        {
            foreach (var e in engines.Concat(retired))
            {
                e?.Dispose();
            }

            SignedInputsMode.Reset();
        }
    }

    // An error row as the oracle checks it: its table, the code its message starts with, and the
    // weight and position its metadata records.
    private static string ErrorKey(string table, IngestErrorCode code, long? weight, long? row) =>
        FormattableString.Invariant($"{table} {IngestErrors.Name(code)} weight={weight?.ToString(CultureInfo.InvariantCulture) ?? "null"} row={row?.ToString(CultureInfo.InvariantCulture) ?? "null"}");

    // The table of a canonical error_view row key: its first cell, (s'table', ...).
    private static string ErrorTable(string key) => key[3..key.IndexOf('\'', 3)];

    // The serial program's error_view rows as ErrorKeys, read back from the row (independently of
    // the engine's own formatting: the message's leading code and the metadata's JSON).
    private static IEnumerable<(object?[] Values, long Weight)> Decode(DbspNet.Core.Collections.ZSet<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64> rows)
    {
        foreach (var (row, w) in rows)
        {
            var table = row[0]!.ToString()!;
            var message = row[1]!.ToString()!;
            using var json = System.Text.Json.JsonDocument.Parse(row[2]!.ToString()!);
            var meta = json.RootElement;
            var code = Enum.GetValues<IngestErrorCode>().Single(c => message.StartsWith(IngestErrors.Name(c) + ":", StringComparison.Ordinal));
            long? Number(string name) => meta.GetProperty(name).ValueKind == System.Text.Json.JsonValueKind.Null ? null : meta.GetProperty(name).GetInt64();
            yield return ([ErrorKey(table, code, Number("weight"), Number("row"))], w.Value);
        }
    }

    /// <summary>The plain run's other engines: the single-query and typed compiles against the batch
    /// oracle, and the parallel program and parallel single-query compiles against their serial
    /// counterparts.</summary>
    private static void AddOtherEngines(
        RandomProgram program,
        int workers,
        List<string> statements,
        HashSet<string> viewSet,
        IProgramEngine serial,
        List<IProgramEngine> engines,
        List<(IProgramEngine Engine, IProgramEngine? Reference)> pairs,
        List<string> refused)
    {
        IProgramEngine? single = SingleQueryEngine.TryCreate(program, SingleQueryEngine.Kind.Structural, 1);
        engines.Add(single!);
        pairs.Add((single!, null));
        var typed = SingleQueryEngine.TryCreate(program, SingleQueryEngine.Kind.Typed, 1);
        if (typed is null)
        {
            refused.Add("typed");
        }
        else
        {
            engines.Add(typed);
            pairs.Add((typed, null));
        }

        if (SqlProgram.TryCompileParallel(statements, viewSet, workers, out var parallel, dialect: program.Family.Dialect))
        {
            var pe = new ParallelProgramEngine(parallel!);
            engines.Add(pe);
            pairs.Add((pe, serial));
        }
        else
        {
            refused.Add("parallel program");
        }

        var pq = SingleQueryEngine.TryCreate(program, SingleQueryEngine.Kind.ParallelStructural, workers);
        if (pq is null)
        {
            refused.Add("parallel query");
        }
        else
        {
            engines.Add(pq);
            pairs.Add((pq, single));
        }

        if (typed is not null)
        {
            var pt = SingleQueryEngine.TryCreate(program, SingleQueryEngine.Kind.ParallelTyped, workers);
            if (pt is null)
            {
                refused.Add("parallel typed");
            }
            else
            {
                engines.Add(pt);
                pairs.Add((pt, typed));
            }
        }
    }

    private static void AddCluster(
        RandomProgram program,
        ClusterPlacement placement,
        Func<long, int, int, int[]>? order,
        InMemoryNetwork? network,
        List<string> statements,
        HashSet<string> viewSet,
        IProgramEngine serial,
        List<IProgramEngine> engines,
        List<(IProgramEngine Engine, IProgramEngine? Reference)> pairs,
        List<string> refused)
    {
        if (!SqlProgram.TryCompileParallel(statements, viewSet, ExecutionShape.SingleProcess(placement.Workers), out var whole, dialect: program.Family.Dialect))
        {
            refused.Add("parallel program");
            return;
        }

        whole!.Dispose();
        try
        {
            SimulatedCluster Life() => new(
                placement,
                (shape, _) => SqlProgram.TryCompileParallel(statements, viewSet, shape, out var p, dialect: program.Family.Dialect)
                    ? p!
                    : throw new InvalidOperationException("the program compiles in one process and not in a group"),
                order,
                network);
            var engine = new ClusterProgramEngine(Life(), network is null ? null : Life);
            engines.Add(engine);
            pairs.Add((engine, serial));
        }
        catch (ExchangeFormatException e) when (e.Problems.All(NoCodecSendsIt))
        {
            refused.Add("cluster program: " + string.Join(", ", e.Problems.Select(p => p.Reason).Distinct()));
        }
    }

    // An INTERVAL or an untyped NULL crosses the exchange (docs/design-distributed.md, D3). Any other refusal is a bug.
    private static bool NoCodecSendsIt(ExchangeProblem p) =>
        p.Reason == ExchangeRefusal.Rows
        && p.Why.EndsWith(", which has no block encoding", StringComparison.Ordinal)
        && (p.Why.Contains("\" is INTERVAL", StringComparison.Ordinal) || p.Why.Contains("\" is an untyped NULL", StringComparison.Ordinal));

    /// <summary>
    /// A value no SQL type can hold, checked independently of the engine's own checks
    /// (docs/design-data-errors.md, the gate): a DATE or TIMESTAMP outside 0001-01-01 to 9999-12-31
    /// (bounds taken from <see cref="DateOnly"/> and <see cref="DateTime"/>, not the engine's
    /// constants), or a DECIMAL with more digits than its column's precision. Null when every cell
    /// is in range.
    /// </summary>
    internal static string? OutOfRange(DbspNet.Core.Collections.ZSet<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64> rows, DbspNet.Sql.Plan.Schema schema)
    {
        var minDays = DateOnly.MinValue.DayNumber - new DateOnly(1970, 1, 1).DayNumber;
        var maxDays = DateOnly.MaxValue.DayNumber - new DateOnly(1970, 1, 1).DayNumber;
        var epochTicks = new DateTime(1970, 1, 1).Ticks;
        var minMicros = (DateTime.MinValue.Ticks - epochTicks) / 10;
        var maxMicros = (DateTime.MaxValue.Ticks - epochTicks) / 10;
        foreach (var (row, _) in rows)
        {
            for (var i = 0; i < row.Count; i++)
            {
                switch (row[i])
                {
                    case Date32 d when d.Days < minDays || d.Days > maxDays:
                        return $"DATE {d.Days} days from 1970-01-01 in column {schema[i].Name}";
                    case Timestamp ts when ts.Microseconds < minMicros || ts.Microseconds > maxMicros:
                        return $"TIMESTAMP {ts.Microseconds} µs from 1970-01-01 in column {schema[i].Name}";
                    case Clast.DatabaseDecimal.Values.Decimal128 m when schema[i].Type is SqlDecimalType dt
                        && System.Numerics.BigInteger.Abs((System.Numerics.BigInteger)m.Mantissa)
                            >= System.Numerics.BigInteger.Pow(10, dt.Precision):
                        return $"DECIMAL mantissa {m.Mantissa} in column {schema[i].Name} of type {dt.Display}";
                }
            }
        }

        return null;
    }

    /// <summary>
    /// The one error every run raised, when they all raised the same recognized SQL data error (same
    /// type, same message): an arithmetic overflow or domain error, a bad text-to-value cast, or an
    /// input-contract failure such as a scalar subquery of two rows. Anything else (a
    /// NullReferenceException beside an overflow, two different messages) is null: a divergence.
    /// With <paramref name="mixed"/> (<see cref="TypeFamily.MixedErrors"/>) the errors may differ,
    /// but each must still be a recognized data error.
    /// </summary>
    internal static string? AgreedError(IReadOnlyList<Exception> errors, bool mixed = false)
    {
        // Every worker that threw counts: a parallel step's AggregateException holds one error per
        // failing worker, and each of them must be the same error.
        var roots = errors.SelectMany(Leaves).ToList();
        var first = roots[0];
        if (!roots.All(IsDataError))
        {
            return null;
        }

        if (roots.All(e => e.GetType() == first.GetType() && string.Equals(e.Message, first.Message, StringComparison.Ordinal)))
        {
            return first.GetType().Name + ": " + first.Message;
        }

        // A tick with several bad rows (TypeFamily.MixedErrors): which one an engine, or a worker,
        // meets first is not defined, so each may raise a different data error.
        return mixed
            ? "mixed: " + string.Join(" | ", roots.Select(e => e.GetType().Name).Distinct().Order(StringComparer.Ordinal))
            : null;
    }

    // #49's gate: two overflows in one step (a SUM's value and a group's weight) may each be the one
    // an engine, or a worker, meets first.

    // An overflow as the row-order digest records it: the type alone. With two overflows in one step,
    // which one is met first follows the order the rows reach the delta (groups are folded in their
    // first-seen order), so every engine may agree on one message in one row order and on the other
    // in the next (nightly on #63, seed 49943292069: a group's COUNT(*) past 2^63 and another's SUM
    // past NUMERIC(12,4)). Every order must still fail at the same tick with an overflow.
    private const string AnOverflow = "OverflowException";
    private static bool IsParallel(string label) => label.StartsWith("parallel", StringComparison.Ordinal);

    private static bool AllOverflow(IEnumerable<Exception> errors) => errors.SelectMany(Leaves).All(e => e is OverflowException);

    private static bool IsDataError(Exception e) => e is ArithmeticException or FormatException or InputContractException;

    private static IEnumerable<Exception> Leaves(Exception e) => Root(e) switch
    {
        AggregateException a => a.InnerExceptions.SelectMany(Leaves),
        var leaf => [leaf],
    };

    internal static Exception Root(Exception e)
    {
        while (e is AggregateException { InnerExceptions.Count: 1 } a)
        {
            e = a.InnerExceptions[0];
        }

        while (e is System.Reflection.TargetInvocationException { InnerException: { } inner })
        {
            e = inner;
        }

        return e;
    }

    /// <summary>
    /// Shrink a diverging program: drop ticks, then pushes, then single changes, keeping each drop
    /// that still diverges and keeps the stream inside the program's contract (a well-formed stream
    /// stays well-formed). Deterministic, so the shrunk program is reproducible from the seed.
    /// </summary>
    public static RandomProgram Shrink(RandomProgram program, int workers, ChaosPlan? chaos = null, int budget = 300) =>
        Shrink(program, candidate => Run(candidate, workers, chaos).Diverged, budget);

    /// <summary>Shrink <paramref name="program"/> while <paramref name="diverges"/> holds (an exception
    /// counts as a divergence).</summary>
    public static RandomProgram Shrink(RandomProgram program, Func<RandomProgram, bool> diverges, int budget = 300)
    {
        var current = program;
        var progress = true;
        while (progress && budget > 0)
        {
            progress = false;
            foreach (var candidate in Candidates(current))
            {
                if (--budget < 0)
                {
                    break;
                }

                if (!WellFormed(candidate))
                {
                    continue;
                }

                bool diverged;
                try
                {
                    diverged = diverges(candidate);
                }
                catch (Exception)
                {
                    diverged = true;
                }

                if (diverged)
                {
                    current = candidate;
                    progress = true;
                    break;
                }
            }
        }

        return current;
    }

    private static IEnumerable<RandomProgram> Candidates(RandomProgram p)
    {
        var ticks = p.Ticks;
        for (var t = ticks.Count - 1; t >= 0; t--)
        {
            yield return p.WithTicks([.. ticks.Where((_, i) => i != t)]);
        }

        for (var t = 0; t < ticks.Count; t++)
        {
            for (var i = ticks[t].Count - 1; i >= 0; i--)
            {
                var copy = ticks.ToList();
                copy[t] = [.. ticks[t].Where((_, j) => j != i)];
                yield return p.WithTicks(copy);
            }
        }

        for (var t = 0; t < ticks.Count; t++)
        {
            for (var i = 0; i < ticks[t].Count; i++)
            {
                var push = ticks[t][i];
                if (push.Changes.Count < 2)
                {
                    continue;
                }

                for (var c = push.Changes.Count - 1; c >= 0; c--)
                {
                    var copy = ticks.ToList();
                    var pushes = ticks[t].ToList();
                    pushes[i] = push with { Changes = [.. push.Changes.Where((_, j) => j != c)] };
                    copy[t] = pushes;
                    yield return p.WithTicks(copy);
                }
            }
        }
    }

    /// <summary>Whether a (shrunk) stream still honours the program's contract: in a well-formed
    /// stream no row's integrated weight goes negative.</summary>
    private static bool WellFormed(RandomProgram p)
    {
        // A planted ingest error's row must survive the shrink, or the push no longer breaks the contract.
        if (p.Ticks.SelectMany(t => t).Any(x => x.Fault is { } f && !x.Changes.Any(c => ReferenceEquals(c.Row, f.Row))))
        {
            return false;
        }

        if (p.Signed)
        {
            return true;
        }

        var counts = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var push in p.Ticks.SelectMany(t => t).Where(x => !x.Violates))
        {
            foreach (var (row, w) in push.Changes)
            {
                var key = push.Table + Cells.RowKey(row);
                var n = counts.GetValueOrDefault(key) + w;
                if (n < 0)
                {
                    return false;
                }

                counts[key] = n;
            }
        }

        return true;
    }
}

/// <summary>Counts of what a batch of programs exercised, for the test log.</summary>
internal sealed class Coverage
{
    private readonly ConcurrentDictionary<string, int> _counts = new(StringComparer.Ordinal);

    public void Add(string what, int n = 1) => _counts.AddOrUpdate(what, n, (_, c) => c + n);

    public void Record(Outcome o)
    {
        Add("programs");
        foreach (var r in o.Refused)
        {
            Add("refused: " + r);
        }

        if (o.AgreedError is { } e)
        {
            Add("agreed error: " + e[..Math.Min(e.Length, 90)]);
        }

        Add("contract rejections checked", o.Rejections);
        foreach (var code in o.RejectedCodes)
        {
            Add("ingest rejection: " + code);
        }

        foreach (var code in o.QuarantinedCodes)
        {
            Add("ingest quarantine: " + code);
        }

        if (o.OrderDependent > 0)
        {
            Add("ticks whose error the optimizer's evaluation order decided", o.OrderDependent);
        }
        Add("views with rows at the end", o.NonEmptyViews);
        if (o.ChaosEvents > 0)
        {
            Add("chaos events carried out", o.ChaosEvents);
        }
    }

    public void Record(ReferenceOutcome o)
    {
        Add("programs");
        if (o.Skipped is { } why)
        {
            Add("duckdb: program skipped, " + why);
            return;
        }

        Add("duckdb: views compared", o.Compared);
        if (o.BothFailed > 0)
        {
            Add("duckdb: views where both failed", o.BothFailed);
        }

        if (o.OverFailed > 0)
        {
            Add("duckdb: view not compared, reads a view that failed", o.OverFailed);
        }

        foreach (var id in o.Excluded)
        {
            Add("duckdb: view not compared, dialect difference " + id);
        }
    }

    /// <summary>What a chaos plan exercises (planned, not necessarily reached: a program that ends in an
    /// agreed error stops before its later events).</summary>
    public void Record(ChaosPlan plan)
    {
        foreach (var (engine, events) in new[] { ("serial", plan.Serial), ("parallel", plan.Parallel) })
        {
            foreach (var e in events)
            {
                Add($"chaos planned: {engine} {(e.Commit ? "" : "uncommitted ")}{(e.Action == ChaosAction.Reshard ? "reshard" : "restore")} ({(e.Runs ? "runs" : "stream")})");
            }

            if (events.Count > 1)
            {
                Add($"chaos planned: {engine} checkpoint after a restore");
            }
        }
    }

    public override string ToString() =>
        string.Join("\n", _counts.OrderBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => $"  {kv.Key}: {kv.Value}"));
}
