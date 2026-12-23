// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Text;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>One push of changes to one table (one <c>TableInput.Push</c> call).</summary>
internal sealed record Push(string Table, IReadOnlyList<(object?[] Row, long Weight)> Changes)
{
    /// <summary>The push breaks the input contract (a NULL in a NOT NULL column, or a negative weight on
    /// an append_only table): every engine must reject it and keep its state (docs/input-contract.md).</summary>
    public bool Violates { get; init; }

    /// <summary>The ingest check a violating push breaks: every engine must reject it with this code
    /// (docs/design-data-errors.md, the gate's ingest family). Null: any rejection (the stream
    /// generator's own violations, before the ingest family).</summary>
    public DbspNet.Sql.Compiler.IngestErrorCode? Expected { get; init; }

    /// <summary>Pushed as an Arrow batch (<see cref="IngestFaults.Batch"/>), not as <c>object?[]</c> rows.</summary>
    public bool Arrow { get; init; }

    /// <summary>The ingest error planted in the push (the ingest family), or null.</summary>
    public IngestFault? Fault { get; init; }
}

/// <summary>One view of a program. <see cref="OracleSql"/> is the same query over base tables only
/// (an earlier view inlined as a CTE), which the batch oracle evaluates.</summary>
internal sealed record ProgramView(string Name, string Sql, string OracleSql);

/// <summary>
/// A generated program: one family's tables, one or two views, and a stream of ticks. Fully
/// determined by (<see cref="Family"/>, <see cref="Seed"/>, <see cref="Signed"/>):
/// <see cref="Generate"/> with the same arguments returns the same program on every machine.
/// </summary>
internal sealed record RandomProgram(
    TypeFamily Family,
    long Seed,
    bool Signed,
    IReadOnlyList<ProgramView> Views,
    IReadOnlyList<IReadOnlyList<Push>> Ticks)
{
    public IEnumerable<string> Statements => Family.Ddl.Concat(Views.Select(v => $"CREATE VIEW {v.Name} AS {v.Sql}"));

    /// <summary>
    /// Build the program for <paramref name="seed"/>. In the default (<paramref name="signed"/> false)
    /// mode the change stream is well-formed: a delete removes a live row, as Feldera assumes and as
    /// the default build requires (docs/input-contract.md row A). In signed mode (the engine compiled
    /// under <c>DBSPNET_SIGNED_INPUTS=on</c>) a delete may remove a row that was never inserted.
    /// </summary>
    /// <param name="ingest">The gate's ingest family (docs/design-data-errors.md): pushes go as Arrow
    /// batches or <c>object?[]</c> rows, and some carry one row or batch error each
    /// (<see cref="StreamGenerator"/>).</param>
    public static RandomProgram Generate(TypeFamily family, long seed, bool signed, bool ingest = false, bool quarantine = false)
    {
        // System.Random(int) is the legacy seeded algorithm: the same sequence on every runtime and
        // architecture, which is what makes a printed seed a reproduction.
        var mixed = Mix(unchecked((ulong)seed ^ ((ulong)(uint)StableHash(family.Name) << 32) ^ (signed ? 0x9E37UL : 0UL)));
        var r = new Random(unchecked((int)(mixed ^ (mixed >> 32))));
        var q = new QueryGenerator(r, family);
        var views = new List<ProgramView>();
        var v1 = q.Query();
        views.Add(new ProgramView("v1", v1, v1));
        if (r.Next(4) == 0)
        {
            var v2 = q.OverView("v1");
            views.Add(new ProgramView("v2", v2, $"WITH v1 AS ({v1}) {v2}"));
        }

        var ticks = new StreamGenerator(r, family, signed, ingest, quarantine).Ticks();
        return new RandomProgram(family, seed, signed, views, ticks);
    }

    private static ulong Mix(ulong z)
    {
        z = unchecked((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL);
        z = unchecked((z ^ (z >> 27)) * 0x94D049BB133111EBUL);
        return z ^ (z >> 31);
    }

    private static int StableHash(string s)
    {
        var h = 17;
        foreach (var ch in s)
        {
            h = unchecked((h * 31) + ch);
        }

        return h;
    }

    public string Describe()
    {
        var sb = new StringBuilder();
        sb.Append(CultureInfo.InvariantCulture, $"family {Family.Name}, seed {Seed}, {(Signed ? "signed" : "well-formed")} stream\n");
        foreach (var s in Statements)
        {
            sb.Append("  ").Append(s).Append(";\n");
        }

        for (var t = 0; t < Ticks.Count; t++)
        {
            sb.Append(CultureInfo.InvariantCulture, $"  tick {t}:");
            if (Ticks[t].Count == 0)
            {
                sb.Append(" (empty)");
            }

            foreach (var p in Ticks[t])
            {
                sb.Append(CultureInfo.InvariantCulture, $" {p.Table}{(p.Arrow ? " (Arrow)" : string.Empty)}[");
                sb.Append(string.Join(", ", p.Changes.Select(c => $"{(c.Weight > 0 ? "+" : string.Empty)}{c.Weight} ({string.Join(", ", c.Row.Select(Cells.Show))})")));
                sb.Append(p.Violates ? $"] (violates the contract{(p.Expected is { } code ? ": " + DbspNet.Sql.Compiler.IngestErrors.Name(code) : string.Empty)}{(p.Fault is { } f ? $", row {p.Changes.Select(c => c.Row).ToList().FindIndex(x => ReferenceEquals(x, f.Row))} column {f.Column}" : string.Empty)})" : "]");
            }

            sb.Append('\n');
        }

        return sb.ToString();
    }

    public RandomProgram WithTicks(IReadOnlyList<IReadOnlyList<Push>> ticks) => this with { Ticks = ticks };
}

/// <summary>Query templates over a family's tables. Every query's first output column is <c>k</c>,
/// an INT, so a second view can group or join on it without knowing the rest of the shape.</summary>
internal sealed class QueryGenerator(Random r, TypeFamily f)
{
    private T Pick<T>(params T[] xs) => xs[r.Next(xs.Length)];

    private string Pred(string x = "x", string y = "y") => Pick(f.Predicates)(r, x, y);

    private string Expr(string x = "x", string y = "y") => Pick(f.Expressions)(r, x, y);

    private string XLit() => Pick(f.XLiterals);

    private string Dir() => Pick("ASC", "DESC") + " NULLS " + Pick("FIRST", "LAST");

    public string Query()
    {
        // Retried until the template applies to the family (some need an orderable or summable type).
        while (true)
        {
            var q = Template(r.Next(30));
            if (q is not null)
            {
                return q;
            }
        }
    }

    private string? Template(int t) => t switch
    {
        0 => $"SELECT k, x, y FROM a WHERE {Pred()}",
        1 => $"SELECT k, {Expr()} AS e1, {Expr()} AS e2 FROM a",
        2 => $"SELECT k, x, y FROM a WHERE {Pred()} {Pick("AND", "OR")} {Pred()}",
        3 => Pick("SELECT DISTINCT k, x FROM a", "SELECT DISTINCT k, x FROM b", "SELECT DISTINCT k, x, y FROM a"),
        4 => GroupByTyped(),
        5 => GroupByExpression(),
        6 => "SELECT k, COUNT(DISTINCT x) AS cd, COUNT(*) AS c, COUNT(y) AS cy FROM a GROUP BY k",
        7 => f.Orderable ? "SELECT COUNT(*) AS k, MIN(x) AS mn, MAX(x) AS mx, COUNT(x) AS cx FROM a" : null,
        8 => Joined("SELECT a.k, a.x, b.x AS bx, b.w", _ => "a.x = b.x"),
        9 => Joined("SELECT a.k, a.x, b.x AS bx", filtered => $"a.k = b.k AND {JoinPredicate(filtered, () => Pick(f.XPairPredicates)(r, "a.x", "b.x"))}"),
        10 => $"SELECT a.k, COUNT(*) AS c, COUNT(b.x) AS cb, COUNT(DISTINCT b.w) AS dw FROM a {Pick("JOIN", "LEFT JOIN")} b ON a.x = b.x GROUP BY a.k",
        11 => $"SELECT k, x FROM a WHERE x {Pick("IN", "NOT IN")} (SELECT x FROM b)",
        12 => $"SELECT k, x FROM a WHERE x {Pick("IN", "NOT IN")} ({XLit()}, {XLit()})",
        13 => "SELECT k, x FROM a WHERE x IN (SELECT b.x FROM b WHERE b.k = a.k)",
        14 => $"SELECT k, x FROM a WHERE {Pick("EXISTS", "NOT EXISTS")} (SELECT 1 FROM b WHERE b.x = {XLit()})",
        15 => $"SELECT k, x FROM a {Pick("UNION", "UNION ALL", "INTERSECT", "EXCEPT")} SELECT k, x FROM b",
        16 => f.Orderable
            ? $"SELECT k, x, y FROM (SELECT k, x, y, z, {Pick("ROW_NUMBER", "RANK", "DENSE_RANK")}() OVER (PARTITION BY k ORDER BY x {Dir()}, y {Dir()}, z) AS rn FROM a) s WHERE rn <= {r.Next(1, 4)}"
            : null,
        // Rank in the output (no TOP-K filter): selecting the rank next to a `rn <= k` filter is
        // refused by the resolver ("the window rank column may only be used in the TOP-K filter").
        17 => f.Orderable
            ? $"SELECT k, x, {Pick("ROW_NUMBER", "RANK", "DENSE_RANK")}() OVER (PARTITION BY k ORDER BY x {Dir()}, y {Dir()}, z) AS rn FROM a"
            : null,
        18 => f.Orderable
            ? $"SELECT k, x, y FROM a ORDER BY x {Dir()}, y {Dir()}, k, z LIMIT {r.Next(1, 5)}"
            : null,
        // A RANGE window's ORDER BY key must be an integer or temporal (the resolver refuses
        // others), so the other families order by z.
        19 => f.Orderable
            ? $"SELECT k, x, {Pick("SUM(z)", "COUNT(*)", "COUNT(y)", "MIN(y)", "MAX(y)")} OVER (PARTITION BY k ORDER BY {(f.RangeOrderable ? "x" : "z")}) AS wa FROM a"
            : null,
        20 => f.Orderable
            ? $"SELECT k, x, y, {Pick("LAG", "LEAD")}(x) OVER (PARTITION BY k ORDER BY x {Dir()}, y {Dir()}, z) AS p FROM a"
            : null,
        21 => $"SELECT k, CASE WHEN {Pred()} THEN x WHEN {Pred()} THEN {XLit()} END AS c1, CASE WHEN {Pred()} THEN y ELSE {Pick(f.YLiterals)} END AS c2 FROM a",
        22 => $"SELECT k, COALESCE(x, {XLit()}) AS c, NULLIF(x, {XLit()}) AS n, x IS DISTINCT FROM {XLit()} AS dd, x IS NULL AS isn FROM a",
        23 => f.Orderable ? $"SELECT k, x FROM a WHERE x {Pick(">", "<=", "=")} (SELECT {Pick("MIN", "MAX")}(x) FROM b)" : null,
        24 => $"SELECT k, COUNT(*) AS c FROM a GROUP BY k HAVING {Pick("COUNT(x) > 1", "COUNT(DISTINCT y) >= 1", f.Orderable ? $"MAX(x) > {XLit()}" : "COUNT(*) > 1")}",
        25 => $"SELECT k, x FROM c {Pick("UNION ALL", "UNION", "EXCEPT")} SELECT k, x FROM d",
        26 => f.Orderable
            ? $"SELECT k, MIN(x) AS mn, MAX(x) AS mx, COUNT(DISTINCT x) AS cd FROM {Pick("c", "d")} GROUP BY k"
            : "SELECT k, COUNT(DISTINCT x) AS cd, COUNT(*) AS n FROM d GROUP BY k",
        27 => $"SELECT a.k, a.x, c.x AS cx FROM a {Pick("JOIN", "LEFT JOIN")} c ON a.k = c.k AND {Pick(f.XPairPredicates)(r, "a.x", "c.x")}",
        28 => f.SummableY
            ? $"SELECT k, SUM(y) AS s, AVG(y) AS av, COUNT(y) AS cy FROM a {Pick(string.Empty, $"WHERE {Pred()} ")}GROUP BY k"
            : $"SELECT k, COUNT(*) AS c FROM a WHERE {Pred()} GROUP BY k",
        _ => f.SummableY
            ? $"SELECT a.k, SUM(a.y) AS s, COUNT(*) AS c FROM a JOIN b ON a.k = b.k GROUP BY a.k"
            : $"SELECT a.k, COUNT(*) AS c FROM a JOIN b ON a.k = b.k WHERE {Pred("a.x", "a.y")} GROUP BY a.k",
    };

    // a joined to b, two outer joins in three with a WHERE over the join. Where a filter may go below an
    // outer join depends on which side's rows it pads, so the conjuncts read either side, both, or whether
    // a side was padded (#97: a FULL JOIN's filter pushed below it, which no template had).
    private string Joined(string select, Func<bool, string> on)
    {
        var join = Pick("JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN");
        var filtered = join != "JOIN" && r.Next(3) != 0;
        var where = filtered
            ? " WHERE " + JoinConjunct() + (r.Next(3) == 0 ? $" {Pick("AND", "OR")} {JoinConjunct()}" : string.Empty)
            : string.Empty;
        return $"{select} FROM a {join} b ON {on(filtered)}{where}";
    }

    // A predicate of a join with a WHERE. A sum may overflow, and whether it is evaluated for a row the WHERE
    // drops depends on the filter being below the join or above it, which SQL leaves to the engine
    // (docs/design-data-errors.md, "Evaluation order"). Only the edge families' comparison allows for that, so
    // the others get no sum there.
    private string JoinPredicate(bool filtered, Func<string> pick)
    {
        while (true)
        {
            var p = pick();
            if (!filtered || f.MixedErrors || !p.Contains(" + ", StringComparison.Ordinal))
            {
                return p;
            }
        }
    }

    private string JoinConjunct() => r.Next(8) switch
    {
        0 or 1 => $"({JoinPredicate(true, () => Pred("a.x", "a.y"))})",
        2 => $"a.k = {r.Next(0, 3)}",
        3 => $"b.k = {r.Next(0, 3)}",
        4 => $"b.w >= {r.Next(0, 3)}",
        5 => Pick("a.k", "a.x", "b.k", "b.x") + Pick(" IS NULL", " IS NOT NULL"),
        6 => $"COALESCE(a.k, b.k) = {r.Next(0, 3)}",
        _ => $"({JoinPredicate(true, () => Pick(f.XPairPredicates)(r, "a.x", "b.x"))})",
    };

    // The same expression text in SELECT and GROUP BY.
    private string GroupByExpression()
    {
        var e = Expr();
        return $"SELECT k, {e} AS g, COUNT(*) AS c FROM a GROUP BY k, {e}";
    }

    private string GroupByTyped()
    {
        var aggs = new List<string> { "COUNT(*) AS c", "COUNT(y) AS cy" };
        if (f.Orderable)
        {
            aggs.Add("MIN(y) AS mn");
            aggs.Add("MAX(y) AS mx");
        }

        if (f.SummableY)
        {
            aggs.Add("SUM(y) AS s");
        }

        return r.Next(2) == 0
            ? $"SELECT k, x, {string.Join(", ", aggs)} FROM a GROUP BY k, x"
            : $"SELECT MIN(k) AS k, x, {string.Join(", ", aggs)} FROM a GROUP BY x";
    }

    /// <summary>A second view over <paramref name="v"/> (whose first column is the INT <c>k</c>).</summary>
    public string OverView(string v) => r.Next(5) switch
    {
        0 => $"SELECT k, COUNT(*) AS n FROM {v} GROUP BY k",
        1 => $"SELECT DISTINCT k FROM {v}",
        2 => $"SELECT {v}.k, b.x, b.w FROM {v} JOIN b ON {v}.k = b.k",
        3 => $"SELECT k FROM {v} {Pick("UNION ALL", "EXCEPT", "INTERSECT")} SELECT k FROM b",
        _ => $"SELECT COUNT(*) AS k, COUNT(DISTINCT k) AS dk FROM {v}",
    };
}
