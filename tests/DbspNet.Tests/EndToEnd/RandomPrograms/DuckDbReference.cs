// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.RegularExpressions;
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DuckDB.NET.Data;
using DuckDB.NET.Native;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>
/// A rewrite of our SQL into DuckDB's spelling of the same meaning (docs/design-robustness.md, Phase 1,
/// "DuckDB rewrites"). <see cref="Families"/> null applies it to every family.
/// </summary>
internal sealed record DuckDbRewrite(string Id, string[]? Families, Regex Pattern, string Replacement, string Reason)
{
    public bool AppliesTo(TypeFamily f) => Families is null || Families.Contains(f.Name);
}

/// <summary>
/// A deliberate dialect difference from DuckDB (docs/design-robustness.md, Phase 1, "DuckDB dialect
/// differences"), for views whose SQL matches <see cref="Pattern"/> in one of <see cref="Families"/>
/// (null: every family). With neither <see cref="OurError"/> nor <see cref="DuckError"/> such a view
/// is not compared. With one, it is compared, and only that side failing alone, with a matching
/// message, is excused. Either way the view is counted under <see cref="Id"/>.
/// </summary>
internal sealed record DuckDbDifference(
    string Id, string[]? Families, Regex Pattern, string Reason, Regex? OurError = null, Regex? DuckError = null)
{
    public bool ErrorOnly => OurError is not null || DuckError is not null;

    public bool Matches(TypeFamily f, string sql) => (Families is null || Families.Contains(f.Name)) && Pattern.IsMatch(sql);
}

/// <summary>A DuckDB session setting the comparison runs with.</summary>
internal sealed record DuckDbSetting(string Id, string Sql, string Reason);

/// <summary>
/// Everything the comparison does to bridge the dialects: rewrites, differences, settings. Each entry
/// has an id, so a test can remove one and see the comparison fail without it
/// (RandomProgramOracleTests).
/// </summary>
internal sealed record DuckDbDialect(
    IReadOnlyList<DuckDbRewrite> Rewrites,
    IReadOnlyList<DuckDbDifference> Differences,
    IReadOnlyList<DuckDbSetting> Session)
{
    public static readonly DuckDbDialect Default = new(DuckDbReference.Rewrites, DuckDbReference.Differences, DuckDbReference.Session);

    public IEnumerable<string> Ids => Rewrites.Select(r => r.Id).Concat(Differences.Select(d => d.Id)).Concat(Session.Select(x => x.Id));

    /// <summary>This dialect without the entry <paramref name="id"/> (which must exist).</summary>
    public DuckDbDialect Without(string id)
    {
        if (!Ids.Contains(id))
        {
            throw new ArgumentException($"no dialect entry '{id}'", nameof(id));
        }

        return new([.. Rewrites.Where(r => r.Id != id)], [.. Differences.Where(d => d.Id != id)], [.. Session.Where(x => x.Id != id)]);
    }

    public string Translate(TypeFamily family, string sql)
    {
        foreach (var rw in Rewrites.Where(r => r.AppliesTo(family)))
        {
            sql = rw.Pattern.Replace(sql, rw.Replacement);
        }

        return sql;
    }
}

/// <summary>What comparing one program with DuckDB found.</summary>
internal sealed record ReferenceOutcome(string? Divergence)
{
    /// <summary>Views compared row for row.</summary>
    public int Compared { get; init; }

    /// <summary>Views both engines failed on (an error in each, messages not compared).</summary>
    public int BothFailed { get; init; }

    /// <summary>Views not compared because they read a view both engines failed on: DuckDB prunes
    /// the columns a view does not read, so it may not evaluate the failing expression there.</summary>
    public int OverFailed { get; init; }

    /// <summary>The <see cref="DuckDbDifference.Id"/> of each view left out.</summary>
    public IReadOnlyList<string> Excluded { get; init; } = [];

    /// <summary>Why the whole program was not compared (a negative final weight), or null.</summary>
    public string? Skipped { get; init; }

    public bool Diverged => Divergence is not null;
}

/// <summary>
/// The reference oracle (docs/design-robustness.md, Phase 1, oracle 3): the batch oracle's views over
/// a program's final tables against DuckDB's, run in-process over the same rows. The batch oracle is
/// itself compared with every incremental engine after every tick (<see cref="ProgramOracle"/>), so
/// this checks the semantics they all share.
/// <para>
/// The comparison is on values, not types: exact numerics (integers of any width, DECIMAL of any
/// scale) compare by exact value, so DuckDB's HUGEINT SUM or TINYINT SIGN equals our BIGINT or INT;
/// a DOUBLE never equals an exact numeric. Doubles compare under our row equality (-0.0 is 0.0, every
/// NaN is one value), which DuckDB's own equality shares. A DuckDB INTERVAL's days fold into its
/// microseconds. DuckDB's DATE ± INTERVAL is a TIMESTAMP; where our column is a DATE, a TIMESTAMP at
/// midnight is that date (and any other TIMESTAMP is not). Both engines failing on a view agree;
/// one failing alone is a divergence. Nothing is rounded.
/// </para>
/// </summary>
internal static class DuckDbReference
{
    /// <summary>Spelling rewrites, applied in order to every statement before DuckDB sees it.</summary>
    public static readonly DuckDbRewrite[] Rewrites =
    [
        new("append-only", null, new Regex(@"\s*WITH \('append_only' = 'true'\)"), "",
            "A table property; DuckDB has no table properties. The contract it states is checked by the engine oracles, and the rejected pushes never reach either side."),
        new("regexp-like", null, new Regex(@"\bREGEXP_LIKE\("), "regexp_matches(",
            "REGEXP_LIKE(s, p) (a match anywhere in s) is DuckDB's regexp_matches(s, p)."),
        new("similar-to", null, new Regex(@"([\w.]+) SIMILAR TO '\(a\|b\)%'"), "regexp_full_match($1, '(?s)(a|b).*')",
            "DuckDB's SIMILAR TO reads its pattern as a regular expression, where % is a literal. The SQL pattern (a|b)% is the full-match regular expression (a|b).* ((?s): . matches a newline too, as % does)."),
        new("integer-division", ["int"], new Regex(@" / NULLIF\("), " // NULLIF(",
            "INTEGER / INTEGER is an integer, truncated toward zero; DuckDB's / on integers gives a DOUBLE, and // is its truncating integer division."),
        new("double-sign", ["double"], new Regex(@"\bSIGN\(([\w.]+)\)"), "CASE WHEN isnan($1) THEN $1 ELSE CAST(SIGN($1) AS DOUBLE) END",
            "SIGN(DOUBLE) is a DOUBLE, and SIGN(NaN) is NaN (Calcite's ARG0, Feldera's sign_d; #24); DuckDB's SIGN is a TINYINT, and 0 for NaN."),
        new("double-division-zero", ["double"], new Regex(@" / ([\w.]+)(?![\w.(])"), " / ($1 + 0.0)",
            "A -0.0 divisor divides as +0.0, so 1/x is +Infinity for both zeros (#23): the two are one value under row equality, so their quotients must be one too. "
            + "DuckDB (and Feldera) divide by -0.0 as IEEE does, giving -Infinity; adding 0.0 maps DuckDB's -0.0 divisor to +0.0 and leaves every other value alone."),
        new("boolean-text", ["boolean"], new Regex(@"CAST\((\w+) AS VARCHAR\)"), "UPPER(CAST($1 AS VARCHAR))",
            "A BOOLEAN's text is TRUE / FALSE (Feldera's cast_to_s_b); DuckDB spells it true / false. In the boolean family only a BOOLEAN or an INTEGER is cast, and UPPER leaves digits alone."),
    ];

    /// <summary>Deliberate dialect differences: the views they match are not compared (each is counted).</summary>
    public static readonly DuckDbDifference[] Differences =
    [
        new("decimal-avg", ["decimal"], new Regex(@"\bAVG\("),
            "AVG(DECIMAL) is a DECIMAL of the argument's scale, rounded (Feldera, SqlDialect.Feldera); DuckDB's is a DOUBLE."),
        new("decimal-division", ["decimal"], new Regex(@" / "),
            "DECIMAL / DECIMAL is a DECIMAL with Feldera's result scale (SqlDialect.Feldera); DuckDB's is a DOUBLE."),
        new("double-text", ["double"], new Regex(@" AS VARCHAR\)"),
            "A DOUBLE's text is ryu's shortest round trip, as Feldera's cast_to_s_fp (1e300, NaN, inf); DuckDB writes 1e+300, nan / -nan. "
            + "We also write -0.0 as 0.0, where Feldera and DuckDB write -0.0: the two are one value under row equality, so their text must be one too."),
        new("decimal-multiply-int64", ["decimal"], new Regex(@" \* "),
            "DuckDB multiplies two DECIMALs of at most 18 digits in 64-bit integers and fails when the product overflows them, though its declared result type (here DECIMAL(21,6)) holds it, and asks for a wider cast. Ours (and Feldera's) is exact in the declared type.",
            DuckError: new Regex(@"Overflow in multiplication of DECIMAL\(18\)")),
        new("decimal-sum-type", ["decimal"], new Regex(@"\bSUM\("),
            "SUM(DECIMAL(p,s)) is a DECIMAL(p,s), as Feldera's (\"results of the same type as the input data\"), and raises when a group's sum does not fit it; DuckDB's is a DECIMAL(38,s).",
            OurError: new Regex(@"The result does not fit NUMERIC\(")),
    ];

    /// <summary>The session settings DuckDB runs with.</summary>
    public static readonly DuckDbSetting[] Session =
    [
        new("threads", "SET threads = 1", "The programs already run in parallel; one DuckDB thread each."),
        new("null-order", "SET default_null_order = 'nulls_last_on_asc_first_on_desc'",
            "NULLs sort as ours (NullCollation.High, PostgreSQL's): last under ASC, first under DESC. Only an ORDER BY without NULLS FIRST / LAST reads it."),
    ];

    public static string Translate(TypeFamily family, string sql) => DuckDbDialect.Default.Translate(family, sql);

    /// <summary>The final contents of every table: the accepted pushes of every tick, summed.</summary>
    public static Dictionary<string, List<(object?[] Row, long Weight)>> FinalTables(RandomProgram program)
    {
        var sums = new Dictionary<string, Dictionary<string, (object?[] Row, long Weight)>>(StringComparer.Ordinal);
        foreach (var t in new[] { "a", "b", "c", "d" })
        {
            sums[t] = new(StringComparer.Ordinal);
        }

        foreach (var push in program.Ticks.SelectMany(t => t).Where(p => !p.Violates))
        {
            foreach (var (row, w) in push.Changes)
            {
                var key = Cells.RowKey(row);
                var cur = sums[push.Table].GetValueOrDefault(key, (row, 0));
                sums[push.Table][key] = (cur.Row, cur.Weight + w);
            }
        }

        return sums.ToDictionary(
            kv => kv.Key,
            kv => kv.Value.Values.Where(x => x.Weight != 0).ToList(),
            StringComparer.Ordinal);
    }

    /// <param name="ours">Our side for a view (test seam); null evaluates the batch oracle.</param>
    public static ReferenceOutcome Run(
        RandomProgram program,
        Func<string, ZSet<StructuralRow, Z64>>? ours = null,
        DuckDbDialect? dialect = null)
    {
        dialect ??= DuckDbDialect.Default;
        var tables = FinalTables(program);
        if (tables.Values.SelectMany(t => t).Any(x => x.Weight < 0))
        {
            // A bag holds no negative multiplicity; such a state has no SQL meaning to compare.
            return new ReferenceOutcome(null) { Skipped = "a negative weight in the final tables" };
        }

        // The batch oracle resolves as the engine oracles' does: under SIGNED_INPUTS for a signed program.
        SignedInputsMode.Enabled = program.Signed;
        try
        {
            return Compare(program, tables, ours, dialect);
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    private static ReferenceOutcome Compare(
        RandomProgram program,
        Dictionary<string, List<(object?[] Row, long Weight)>> tables,
        Func<string, ZSet<StructuralRow, Z64>>? ours,
        DuckDbDialect dialect)
    {
        var oracle = new BatchOracle(program);
        foreach (var (table, rows) in tables)
        {
            oracle.Push(table, rows);
        }

        using var duck = new DuckDBConnection("Data Source=:memory:");
        duck.Open();
        foreach (var setting in dialect.Session)
        {
            Execute(duck, setting.Sql);
        }

        foreach (var ddl in program.Family.Ddl)
        {
            Execute(duck, dialect.Translate(program.Family, ddl));
        }

        foreach (var (table, rows) in tables)
        {
            Load(duck, program.Family, table, rows);
        }

        var excluded = new List<string>();
        var compared = 0;
        var bothFailed = 0;
        var overFailed = 0;
        var failed = new List<string>();
        foreach (var view in program.Views)
        {
            if (failed.Any(f => Regex.IsMatch(view.OracleSql, $@"\b{Regex.Escape(f)}\b")))
            {
                overFailed++;
                continue;
            }

            var diff = dialect.Differences.FirstOrDefault(d => !d.ErrorOnly && d.Matches(program.Family, view.OracleSql));
            if (diff is not null)
            {
                excluded.Add(diff.Id);
                continue;
            }

            var schema = oracle.Schema(view.Name);
            Exception? ourError = null;
            SortedDictionary<string, long>? want = null;
            try
            {
                want = OurKeys(ours is null ? oracle.Evaluate(view.Name) : ours(view.Name), schema);
            }
            catch (Exception ex)
            {
                ourError = ProgramOracle.Root(ex);
            }

            var duckSql = dialect.Translate(program.Family, view.OracleSql);
            Exception? duckError = null;
            SortedDictionary<string, long>? got = null;
            try
            {
                got = DuckKeys(duck, duckSql, schema);
            }
            catch (DuckDBException ex)
            {
                duckError = ex;
            }

            if (ourError is not null || duckError is not null)
            {
                if (ourError is not null && duckError is not null)
                {
                    bothFailed++;
                    failed.Add(view.Name);
                    continue;
                }

                var excuse = dialect.Differences.FirstOrDefault(d => d.Matches(program.Family, view.OracleSql)
                    && (ourError is not null
                        ? d.OurError is { } e && e.IsMatch(ourError.Message)
                        : d.DuckError is { } de && de.IsMatch(duckError!.Message)));
                if (excuse is not null)
                {
                    excluded.Add(excuse.Id);
                    failed.Add(view.Name);
                    continue;
                }

                return Diverge(
                    $"view {view.Name}: {(ourError is null ? "DuckDB" : "the batch oracle")} failed and {(ourError is null ? "the batch oracle" : "DuckDB")} did not\n"
                    + $"    batch oracle: {(ourError is null ? "ok" : ourError.GetType().Name + ": " + ourError.Message)}\n"
                    + $"    DuckDB: {(duckError is null ? "ok" : duckError.Message.Split('\n')[0])}\n"
                    + $"    DuckDB SQL: {duckSql}");
            }

            compared++;
            if (!Cells.Same(want!, got!))
            {
                return Diverge(
                    $"view {view.Name}: DuckDB ≠ batch oracle (expected = batch oracle, got = DuckDB)\n"
                    + Cells.Diff(want!, got!) + "\n"
                    + $"    DuckDB SQL: {duckSql}");
            }
        }

        return new ReferenceOutcome(null) { Compared = compared, BothFailed = bothFailed, OverFailed = overFailed, Excluded = excluded };

        ReferenceOutcome Diverge(string message) =>
            new(message) { Compared = compared, BothFailed = bothFailed, OverFailed = overFailed, Excluded = excluded };
    }

    private static void Execute(DuckDBConnection c, string sql)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    /// <summary>Append each row as many times as its weight (a bag).</summary>
    private static void Load(DuckDBConnection c, TypeFamily family, string table, List<(object?[] Row, long Weight)> rows)
    {
        var types = TableTypes(family, table);
        using var appender = c.CreateAppender(table);
        foreach (var (row, weight) in rows)
        {
            for (var n = 0; n < weight; n++)
            {
                var r = appender.CreateRow();
                for (var i = 0; i < row.Length; i++)
                {
                    r = Append(r, row[i], types[i]);
                }

                r.EndRow();
            }
        }
    }

    private static SqlType[] TableTypes(TypeFamily family, string table)
    {
        var ddl = family.Ddl.Single(d => d.StartsWith($"CREATE TABLE {table} ", StringComparison.Ordinal));
        var plan = SingleQueryEngine.Resolve(family.Ddl, $"SELECT * FROM {table}");
        _ = ddl;
        return [.. plan.Schema.Columns.Select(c => c.Type)];
    }

    private static IDuckDBAppenderRow Append(IDuckDBAppenderRow r, object? v, SqlType type) => v switch
    {
        null => r.AppendNullValue(),
        bool b => r.AppendValue(b),
        int i => r.AppendValue(i),
        long l => r.AppendValue(l),
        double d => r.AppendValue(d),
        string s => r.AppendValue(s),
        Utf8String u => r.AppendValue(u.ToString()),
        Decimal128 m when type is SqlDecimalType dt => r.AppendValue(decimal.Parse(ExactText(m.Mantissa, dt.Scale, normalize: false), CultureInfo.InvariantCulture)),
        Date32 d => r.AppendValue((DateOnly?)d.ToDateOnly()),
        Timestamp t => r.AppendValue((DateTime?)DateTime.UnixEpoch.AddTicks(t.Microseconds * 10)),
        _ => throw new NotSupportedException($"no DuckDB value for {v.GetType().Name} ({type})"),
    };

    // ---- the comparison keys ----

    /// <summary>Our view as a map of comparison key → weight.</summary>
    internal static SortedDictionary<string, long> OurKeys(ZSet<StructuralRow, Z64> z, Schema schema)
    {
        var map = new SortedDictionary<string, long>(StringComparer.Ordinal);
        foreach (var kv in z)
        {
            var cells = new string[kv.Key.Count];
            for (var i = 0; i < cells.Length; i++)
            {
                cells[i] = OurKey(kv.Key[i], schema[i].Type);
            }

            var key = "(" + string.Join(", ", cells) + ")";
            map[key] = map.GetValueOrDefault(key) + kv.Value.Value;
        }

        foreach (var k in map.Where(kv => kv.Value == 0).Select(kv => kv.Key).ToList())
        {
            map.Remove(k);
        }

        return map;
    }

    internal static string OurKey(object? v, SqlType type) => v switch
    {
        null => "∅",
        Decimal128 m when type is SqlDecimalType dt => "x" + ExactText(m.Mantissa, dt.Scale, normalize: true),
        int or long or short or sbyte or byte => "x" + Convert.ToInt64(v, CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture),
        _ => Cells.Key(v),
    };

    /// <summary>DuckDB's result as a map of comparison key → row count.</summary>
    private static SortedDictionary<string, long> DuckKeys(DuckDBConnection c, string sql, Schema schema)
    {
        var map = new SortedDictionary<string, long>(StringComparer.Ordinal);
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        using var reader = cmd.ExecuteReader();
        if (reader.FieldCount != schema.Count)
        {
            throw new InvalidOperationException($"DuckDB returned {reader.FieldCount} columns, the batch oracle {schema.Count}");
        }

        while (reader.Read())
        {
            var cells = new string[reader.FieldCount];
            for (var i = 0; i < cells.Length; i++)
            {
                cells[i] = DuckKey(reader, i, schema[i].Type);
            }

            var key = "(" + string.Join(", ", cells) + ")";
            map[key] = map.GetValueOrDefault(key) + 1;
        }

        return map;
    }

    internal static string DuckKey(DuckDBDataReader r, int i, SqlType ours)
    {
        if (r.IsDBNull(i))
        {
            return "∅";
        }

        var duckType = r.GetDataTypeName(i);
        if (duckType == "Interval")
        {
            var iv = r.GetFieldValue<DuckDBInterval>(i);
            return Cells.Key(new Interval(iv.Months, checked((iv.Days * 86_400_000_000L) + unchecked((long)iv.Micros))));
        }

        return DuckValueKey(r.GetValue(i), duckType, ours);
    }

    /// <summary>The key of one DuckDB cell value (<paramref name="duckType"/> is DuckDB's type name).</summary>
    internal static string DuckValueKey(object v, string duckType, SqlType ours) => v switch
    {
        bool b => Cells.Key(b),
        sbyte or byte or short or ushort or int or uint or long => "x" + Convert.ToInt64(v, CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture),
        ulong u => "x" + u.ToString(CultureInfo.InvariantCulture),
        BigInteger bi => "x" + bi.ToString(CultureInfo.InvariantCulture),
        // HUGEINT (SUM of an integer): BigInteger from the 1.5 client, Int128 from 2.0.
        Int128 h => "x" + h.ToString(CultureInfo.InvariantCulture),
        UInt128 uh => "x" + uh.ToString(CultureInfo.InvariantCulture),
        decimal d => "x" + NormalizeDecimal(d),
        double d => Cells.Key(d),
        float f => Cells.Key(f),
        string s => Cells.Key(s),
        DateOnly d => Cells.Key(Date32.FromDateOnly(d)),
        DateTime dt when duckType == "Date" => Cells.Key(Date32.FromDateOnly(DateOnly.FromDateTime(dt))),
        DateTime dt when ours is SqlDateType && dt.TimeOfDay == TimeSpan.Zero => Cells.Key(Date32.FromDateOnly(DateOnly.FromDateTime(dt))),
        DateTime dt => Cells.Key(new Timestamp((dt.Ticks - DateTime.UnixEpoch.Ticks) / 10)),
        _ => v.GetType().Name + ":" + Convert.ToString(v, CultureInfo.InvariantCulture),
    };

    private static string NormalizeDecimal(decimal d)
    {
        var bits = decimal.GetBits(d);
        var scale = (bits[3] >> 16) & 0xFF;
        var mantissa = new BigInteger((uint)bits[0]) | (new BigInteger((uint)bits[1]) << 32) | (new BigInteger((uint)bits[2]) << 64);
        if (bits[3] < 0)
        {
            mantissa = -mantissa;
        }

        return ExactText(mantissa, scale, normalize: true);
    }

    /// <summary>The decimal text of mantissa × 10^-scale; <paramref name="normalize"/> drops trailing
    /// fractional zeros (so 1.2500 and 1.25 are one value).</summary>
    internal static string ExactText(BigInteger mantissa, int scale, bool normalize)
    {
        var neg = mantissa.Sign < 0;
        var digits = BigInteger.Abs(mantissa).ToString(CultureInfo.InvariantCulture);
        if (scale > 0)
        {
            digits = digits.PadLeft(scale + 1, '0');
            var whole = digits[..^scale];
            var frac = digits[^scale..];
            if (normalize)
            {
                frac = frac.TrimEnd('0');
            }

            digits = frac.Length == 0 ? whole : whole + "." + frac;
        }

        return (neg && digits.Any(ch => ch is >= '1' and <= '9') ? "-" : "") + digits;
    }

    internal static string ExactText(Int128 mantissa, int scale, bool normalize) =>
        ExactText(BigInteger.Parse(mantissa.ToString(CultureInfo.InvariantCulture), CultureInfo.InvariantCulture), scale, normalize);

    /// <summary>A list of the rewrites and differences, for a failure message.</summary>
    public static string DescribeDialect(TypeFamily f)
    {
        var sb = new StringBuilder();
        foreach (var rw in Rewrites.Where(r => r.AppliesTo(f)))
        {
            sb.Append(CultureInfo.InvariantCulture, $"  rewrite {rw.Id}\n");
        }

        return sb.ToString();
    }
}
