// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Persistence;
using DbspNet.Sql.Compiler;

namespace DbspNet.Benchmarks;

/// <summary>
/// Whether <see cref="ScalarCompareJoinPrototypes"/> answer as the SQL says, tick by tick, on small random
/// tables with NULLs, scalars that become empty, deletes and re-inserts: against answers computed here from the
/// raw rows, never from the plan. <c>scalarpar check [seeds]</c>.
/// </summary>
internal static class ScalarCompareJoinCheck
{
    private sealed record O(long Id, long? K, long? Amt);

    private sealed record I(long Id, long? K, long? Qty);

    /// <summary>Passes: does the outer row pass, given the inner rows? Throws where SQL raises.</summary>
    private sealed record Case(string Name, string Where, Func<O, IEnumerable<I>, bool> Passes, bool Raises = false, string[]? Kinds = null, string Column = "o.amt", Func<O, long?>? Value = null);

    private static long? Sum(IEnumerable<I> rows)
    {
        var values = rows.Where(r => r.Qty is not null).Select(r => r.Qty!.Value).ToList();
        return values.Count == 0 ? null : values.Sum();
    }

    private static readonly Case[] Cases =
    [
        new("gt", "o.amt * 3 > (SELECT SUM(i.qty) FROM i)", (o, i) => o.Amt * 3 > Sum(i)),
        new("ge", "o.amt >= (SELECT SUM(i.qty) FROM i)", (o, i) => o.Amt >= Sum(i)),
        new("lt", "o.amt < (SELECT SUM(i.qty) FROM i)", (o, i) => o.Amt < Sum(i)),
        new("le", "o.amt <= (SELECT SUM(i.qty) FROM i)", (o, i) => o.Amt <= Sum(i)),
        new("eq", "o.amt = (SELECT MAX(i.qty) FROM i)", (o, i) => o.Amt is { } a && a == i.Max(r => r.Qty)),
        new("no_row", "o.amt > (SELECT SUM(i.qty) FROM i HAVING COUNT(*) > 2)", (o, i) => i.Count() > 2 && o.Amt > Sum(i)),
        new("corr", "o.amt * 2 > (SELECT SUM(i.qty) FROM i WHERE i.k = o.k)", (o, i) => o.Amt * 2 > Sum(i.Where(r => r.K == o.K && r.K is not null))),
        new("corr_count", "o.amt > (SELECT COUNT(*) FROM i WHERE i.k = o.k)", (o, i) => o.Amt > i.LongCount(r => r.K == o.K && r.K is not null)),

        // Not a comparison of one side with the other: option 1 only.
        new("any", "o.amt + (SELECT SUM(i.qty) FROM i) > 3 OR o.k = 1", (o, i) => o.Amt + Sum(i) > 3 || o.K == 1, Kinds: ["filter"]),

        // Predicates that raise: on an outer row, and on the scalar.
        new("raise_outer", "12 / o.amt > (SELECT SUM(i.qty) FROM i)", (o, i) => (o.Amt is { } a ? 12 / a : null) > Sum(i), Raises: true),
        new("raise_scalar", "o.amt > 12 / (SELECT COUNT(*) FROM i)", (o, i) => 12 / i.LongCount() is var t && o.Amt > t, Raises: true, Kinds: ["filter"]),
        new("raise_pair", "12 / (o.amt + (SELECT COUNT(*) FROM i) - 4) > 2", (o, i) => (o.Amt + i.LongCount() - 4 is { } d ? 12 / d : null) > 2, Raises: true, Kinds: ["filter"]),

        // Raises for an outer row with no inner row, and only for one (the subquery's value over no rows).
        // The engine alone: it computes that value for the keys of the outer rows, in the join, so there is no plain join to replace.
        new("raise_empty", "o.amt > (SELECT 12 / COUNT(*) FROM i WHERE i.k = o.k)", (o, i) => 12 / i.LongCount(r => r.K == o.K && r.K is not null) is var t && o.Amt > t, Raises: true, Kinds: []),

        // The projection raises on a row that passes, and only on one.
        new("raise_select", "o.amt > (SELECT SUM(i.qty) FROM i)", (o, i) => o.Amt > Sum(i), Raises: true, Column: "12 / o.amt", Value: o => 12 / o.Amt),
    ];

    private sealed record Tick(List<(object?[], long)> O, List<(object?[], long)> I, Dictionary<string, long>? View);

    public static int Run(int seeds)
    {
        var failed = 0;
        Parallel.ForEach(Cases, c =>
        {
            int ticks = 0, raised = 0, nonEmpty = 0;
            for (var seed = 0; seed < seeds; seed++)
            {
                var data = Generate(c, seed);
                ticks += data.Count;
                raised += data[^1].View is null ? 1 : 0;
                nonEmpty += data.Count(t => t.View is { Count: > 0 });
                foreach (var w in new[] { 0, 1, 2, 4 })
                {
                    foreach (var how in (c.Kinds ?? ScalarCompareJoinPrototypes.Kinds).Prepend(""))
                    {
                        if (Problem(c, data, w, how) is { } problem)
                        {
                            Interlocked.Increment(ref failed);
                            Console.Error.WriteLine($"{c.Name} seed={seed} W={w} {(how == "" ? "today" : how)}: {problem}");
                        }
                    }
                }
            }

            Console.WriteLine($"{c.Name,-13} {seeds} seeds, {ticks} ticks, {nonEmpty} with rows in the view, {raised} runs that raise: {string.Join(", ", (c.Kinds ?? ScalarCompareJoinPrototypes.Kinds).Prepend("today"))}");
        });
        if (SignedProblem() is { } signed)
        {
            failed++;
            Console.Error.WriteLine(signed);
        }

        Console.WriteLine(failed == 0 ? "all agree with the raw rows" : $"{failed} FAILED");
        return failed == 0 ? 0 : 1;
    }

    // Under DBSPNET_SIGNED_INPUTS a scalar subquery may hold several rows whose weights cancel: the prototypes, which
    // read one row, must refuse it, and still take an aggregate.
    private static string? SignedProblem()
    {
        bool Takes(string scalar)
        {
            try
            {
                _ = new ScalarCompareJoinPrototypes.Shape(SqlProgram.Resolve(Sql($"o.amt > ({scalar})", "o.amt"), Outputs).Views[0].Query);
                return true;
            }
            catch (NotSupportedException)
            {
                return false;
            }
        }

        SignedInputsMode.Enabled = true;
        try
        {
            return Takes("SELECT i.qty FROM i") ? "signed inputs: a scalar with several weighted rows was not refused"
                : !Takes("SELECT SUM(i.qty) FROM i") ? "signed inputs: an aggregate was refused"
                : null;
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    private static readonly HashSet<string> Outputs = new(["v"], StringComparer.Ordinal);

    private static string[] Sql(string where, string column) =>
    [
        "CREATE TABLE o (id BIGINT NOT NULL, k BIGINT, amt BIGINT)",
        "CREATE TABLE i (id BIGINT NOT NULL, k BIGINT, qty BIGINT)",
        $"CREATE VIEW v AS SELECT o.id, {column} AS x FROM o WHERE {where}",
    ];

    // The ticks up to the first that must raise (its View is null).
    private static List<Tick> Generate(Case c, int seed)
    {
        if (c.Name == "raise_select" && seed == 0)
        {
            // An outer row that would pass the new scalar and raise in the projection, deleted as the scalar moves.
            return
            [
                new Tick([([0L, 1L, 0L], 1), ([1L, 1L, 5L], 1)], [([2L, 1L, 1L], 1)], new() { ["1,2"] = 1 }),
                new Tick([([0L, 1L, 0L], -1)], [([3L, 1L, -2L], 1)], new() { ["1,2"] = 1 }),
            ];
        }

        var rng = new Random(seed);
        var outer = new List<O>();
        var inner = new List<I>();
        long id = 0;
        var matched = c.Name == "raise_empty";
        long? Key() => rng.Next(6) == 0 && !matched ? null : rng.Next(3);
        long? Amount(int lo, int hi) => rng.Next(6) == 0 ? null : rng.Next(lo, hi);
        var ticks = new List<Tick>();
        for (var t = 0; t < 40; t++)
        {
            var (to, ti) = (new List<(object?[], long)>(), new List<(object?[], long)>());
            void AddO(O o, long w)
            {
                to.Add(([o.Id, o.K, o.Amt], w));
                _ = w > 0 ? AddTo(outer, o) : outer.Remove(o);
            }

            void AddI(I i, long w)
            {
                ti.Add(([i.Id, i.K, i.Qty], w));
                _ = w > 0 ? AddTo(inner, i) : inner.Remove(i);
            }

            // Zeros are rare where they raise, so most runs get far enough to have state.
            long? Amt() => Amount(-6, 7) is { } a ? (c.Raises && a == 0 && rng.Next(40) > 0 ? 1 : a) : null;
            for (var n = rng.Next(t == 0 ? 20 : 4); n > 0; n--)
            {
                AddO(new O(id++, Key(), Amt()), 1);
            }

            for (var n = rng.Next(3); n > 0 && outer.Count > 0; n--)
            {
                AddO(outer[rng.Next(outer.Count)], -1);
            }

            for (var n = rng.Next(t == 0 ? 12 : 3) + (matched && t == 0 ? 12 : 0); n > 0; n--)
            {
                AddI(new I(id++, Key(), Amount(-3, 5)), 1);
            }

            for (var n = rng.Next(12) == 0 ? inner.Count : rng.Next(3); n > 0 && inner.Count > 0; n--)
            {
                AddI(inner[rng.Next(inner.Count)], -1);
            }

            Dictionary<string, long>? view = [];
            try
            {
                foreach (var o in outer.Where(o => c.Passes(o, inner)))
                {
                    view[$"{o.Id},{(c.Value is { } value ? value(o) : o.Amt)}"] = 1;
                }
            }
            catch (DivideByZeroException)
            {
                view = null;
            }

            ticks.Add(new Tick(to, ti, view));
            if (view is null)
            {
                break;
            }
        }

        return ticks;
    }

    private static bool AddTo<T>(List<T> rows, T row)
    {
        rows.Add(row);
        return true;
    }

    // A prototype replaces the plain join, so it needs the engine's own fold (FilteredScalarJoinOp) off; "today" is
    // the engine as it is.
    private static string? Problem(Case c, List<Tick> ticks, int w, string how)
    {
        ScalarFilterFoldMode.Enabled = how == "";
        try
        {
            return ProblemCore(c, ticks, w, how);
        }
        finally
        {
            ScalarFilterFoldMode.Enabled = true;
        }
    }

    private static string? ProblemCore(Case c, List<Tick> ticks, int w, string how)
    {
        var (sql, outputs) = (Sql(c.Where, c.Column), Outputs);
        CompiledProgram? serial = null;
        ParallelCompiledProgram? parallel = null;
        if (w == 0)
        {
            serial = SqlProgram.Compile(sql, outputs, ArrowSqlSnapshotCodecs.Instance);
        }
        else if (!SqlProgram.TryCompileParallel(sql, outputs, w, out parallel, ArrowSqlSnapshotCodecs.Instance))
        {
            return "does not compile in parallel";
        }

        using var _ = parallel;
        if (how != "")
        {
            var view = SqlProgram.Resolve(sql, outputs).Views[0].Query;
            foreach (var circuit in serial is null ? parallel!.Circuit.Replicas : (IEnumerable<RootCircuit>)[serial.Circuit])
            {
                ScalarCompareJoinPrototypes.Swap(circuit, new ScalarCompareJoinPrototypes.Shape(view), how);
            }
        }

        for (var t = 0; t < ticks.Count; t++)
        {
            var tick = ticks[t];
            Exception? error = null;
            try
            {
                if (serial is not null)
                {
                    serial.Table("o").Push(tick.O);
                    serial.Table("i").Push(tick.I);
                    serial.Step();
                }
                else
                {
                    parallel!.Table("o").Push(tick.O);
                    parallel.Table("i").Push(tick.I);
                    parallel.Step();
                }
            }
            catch (Exception e)
            {
                error = e;
            }

            if (tick.View is null || error is not null)
            {
                return tick.View is null && error is not null && error.ToString().Contains("DivideByZero", StringComparison.Ordinal) ? null
                    : $"tick {t}: must {(tick.View is null ? "raise" : "not raise")}, got {error?.ToString() ?? "no error"}";
            }

            var got = new Dictionary<string, long>();
            foreach (var (row, weight) in serial?.Outputs["v"].CurrentView ?? parallel!.Outputs["v"].CurrentView)
            {
                got[$"{row[0]},{row[1]}"] = weight.Value;
            }

            if (got.Count != tick.View.Count || got.Any(kv => tick.View.GetValueOrDefault(kv.Key) != kv.Value))
            {
                return $"tick {t}: view [{string.Join(" ", got)}], must be [{string.Join(" ", tick.View)}]";
            }
        }

        return null;
    }
}
