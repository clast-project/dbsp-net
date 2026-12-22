// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// The programs scripts/migration-history.sh runs on the builds from before and after MigrationHistory's
// changes, each with the changes that flag it.
using System.Globalization;
using System.Text.Json;
using DbspNet.Persistence.Migration;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Tests.EndToEnd.RandomPrograms;

namespace DbspNet.Tests.Persistence;

internal static class MigrationHistoryCases
{
    private const long FirstSeed = 97_000_000;

    /// <summary>Write one JSON object a line: the program, its ticks, and the ids of the changes that flag it.</summary>
    public static async Task WriteAsync(string path, int seeds)
    {
        await using var file = new StreamWriter(path);
        foreach (var family in new[] { "int", "varchar", "double" }.Select(TypeFamily.ByName))
        {
            for (var i = 0; i < seeds; i++)
            {
                var random = RandomProgram.Generate(family, FirstSeed + i, signed: false);
                await WriteCaseAsync(file, $"{family}-{i}", random, [.. random.Statements], [.. random.Views.Select(v => v.Name)]);

                // The same stream under a query of a shape the changes are about.
                var r = new Random(i);
                var views = Placed(r, Targeted(r));
                await WriteCaseAsync(file, $"{family}-{i}-targeted", random, [.. family.Ddl, .. views], ["v1"]);
            }
        }
    }

    private static async Task WriteCaseAsync(StreamWriter file, string name, RandomProgram stream, string[] statements, string[] outputs)
    {
        string[] flags;
        try
        {
            var program = StateMigration.Describe(statements, SqlProgram.Compile(statements, outputs.ToHashSet(StringComparer.Ordinal)));
            flags = [.. MigrationHistory.Changes.Where(c => c.Affects(program)).Select(c => c.Id)];
        }
        catch (Exception e) when (e is NotSupportedException or ParseException or ResolveException)
        {
            flags = ["refused"]; // this build does not compile it, so `migrate` refuses it too
        }

        await file.WriteLineAsync(JsonSerializer.Serialize(new
        {
            name,
            statements,
            outputs,
            flags,
            ticks = stream.Ticks.Select(t => t.Where(p => !p.Violates).Select(p => new
            {
                table = p.Table,
                rows = p.Changes.Select(c => new { weight = c.Weight, row = c.Row.Select(Cell).ToArray() }).ToArray(),
            }).ToArray()).ToArray(),
        }));
    }

    private static string? Cell(object? v) => v switch
    {
        null => null,
        int i => "i" + i.ToString(CultureInfo.InvariantCulture),
        long l => "l" + l.ToString(CultureInfo.InvariantCulture),
        double d => "d" + BitConverter.DoubleToInt64Bits(d).ToString(CultureInfo.InvariantCulture),
        string s => "s" + s,
        _ => throw new InvalidOperationException($"no case form for a {v.GetType().Name}"),
    };

    private static string Targeted(Random r)
    {
        T Pick<T>(params T[] xs) => xs[r.Next(xs.Length)];
        string Conjunct() => Pick(
            "a.k = 1", "b.k = 1", "b.w >= 1", "a.z > 0", "a.k IS NULL", "b.k IS NULL", "a.k IS NOT NULL", "b.x IS NOT NULL",
            "COALESCE(a.k, b.k) = 1", "a.k < b.w", "a.x = b.x", "1 = 1", "NOT (a.k = 2)");
        var where = Conjunct() + Pick(string.Empty, " AND " + Conjunct(), " OR " + Conjunct());
        var on = Pick("a.k = b.k", "a.x = b.x", "a.k = b.k AND a.x = b.x", "a.k = b.k AND a.z > b.w", "a.k = b.k AND a.z > 0");
        var correlated = Pick("b.k = a.k", "b.x = a.x", "b.k = a.k AND b.w > 0");
        var scalar = Pick(
            "COUNT(*)", "COUNT(b.w)", "COUNT(DISTINCT b.w)", "COUNT(*) + 1", "COALESCE(SUM(b.w), 0)", "COALESCE(COUNT(*), 7)", "SUM(b.w)",
            "MAX(b.w)", "MIN(b.w) + 1", "CASE WHEN COUNT(*) = 0 THEN 5 ELSE 6 END", "NULLIF(COUNT(*), 0)");
        var member = Pick(
            "a.x NOT IN (SELECT b.x FROM b)", "a.x IN (SELECT b.x FROM b)", "a.x NOT IN (SELECT b.x FROM b WHERE b.k = a.k)",
            "a.x IN (SELECT b.x FROM b WHERE b.k = a.k)", "NOT EXISTS (SELECT 1 FROM b WHERE b.k = a.k)",
            "EXISTS (SELECT 1 FROM b WHERE b.k = a.k)", "NOT EXISTS (SELECT 1 FROM b WHERE b.w > 1)");
        return r.Next(8) switch
        {
            0 or 1 => $"SELECT a.k, a.z, b.w FROM a {Pick("FULL", "FULL", "LEFT", "RIGHT")} JOIN b ON {on} WHERE {where}",
            2 => $"SELECT a.k, COUNT(*) AS c FROM a {Pick("FULL", "LEFT", "RIGHT")} JOIN b ON {on} WHERE {where} GROUP BY a.k",
            3 => $"SELECT s.k, s.w FROM (SELECT a.k, b.w, b.k AS bk FROM a FULL JOIN b ON {on}) s WHERE {Pick("s.k = 1", "s.w >= 1", "s.bk IS NULL")}",
            4 => $"SELECT a.k, (SELECT {scalar} FROM b WHERE {correlated}) AS m FROM a",
            5 => $"SELECT a.k, a.z FROM a WHERE (SELECT {scalar} FROM b WHERE {correlated}) {Pick("= 0", "> 0", "< 2", "IS NULL")}",
            6 => $"SELECT * FROM a WHERE {member}",
            _ => $"SELECT * FROM a JOIN d ON a.z = d.k WHERE a.x NOT IN (SELECT b.x FROM b){Pick(string.Empty, " AND a.z > 0")}",
        };
    }

    // The query as the output v1, or below it: in another view, a CTE or a branch of a union.
    private static string[] Placed(Random r, string query) => r.Next(6) switch
    {
        0 => ["CREATE VIEW v0 AS " + query, "CREATE VIEW v1 AS SELECT COUNT(*) AS n FROM v0"],
        1 => [$"CREATE VIEW v1 AS WITH q AS ({query}) SELECT COUNT(*) AS n FROM q"],
        2 => [$"CREATE VIEW v1 AS SELECT COUNT(*) AS n FROM ({query}) s UNION ALL SELECT k FROM d"],
        _ => ["CREATE VIEW v1 AS " + query],
    };
}
