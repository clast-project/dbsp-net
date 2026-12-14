// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// design-tpcdi-batch1 §8h: MD5 over a || chain (dbt's surrogate key,
// md5(cast(coalesce(cast(x as varchar), '...') || '-' || ... as varchar))) writes each part's text into one
// UTF-8 buffer and hashes it there. The digest is an output column (sk_trade_id), so every cast's text must
// be byte-identical to the string path's for every type the chain can cast, under both numeric dialects;
// and the fused form must allocate only the digest.
using System.Security.Cryptography;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

public class FusedMd5ConcatTests
{
    private const string Ddl =
        "CREATE TABLE t (i INT, l BIGINT, d DOUBLE, r REAL, b BOOLEAN, dt DATE, s VARCHAR, ts TIMESTAMP, " +
        "tm TIME, m DECIMAL(10, 2), w DECIMAL(38, 10))";

    private const string Null = "'_dbt_utils_surrogate_key_null_'";

    private static string Key(params string[] columns) =>
        "md5(cast(" + string.Join(" || '-' || ",
            columns.Select(c => $"coalesce(cast({c} as varchar), {Null})")) + " as varchar))";

    public static TheoryData<string> Queries => new()
    {
        // dbt's spelling over every castable type.
        "SELECT i, " + Key("i", "l", "d", "r", "b", "dt", "s", "ts", "tm", "m", "w") + " AS k FROM t",
        // The dim_trade shape exactly.
        "SELECT i, " + Key("i", "ts") + " AS k FROM t",
        // Bare || with nullable parts: any NULL part makes the digest NULL.
        "SELECT i, md5(s || '-' || cast(i as varchar) || cast(ts as varchar)) AS k FROM t",
        // TRY_CAST, a cast to a sized VARCHAR, TEXT, and no outer cast.
        "SELECT i, md5(coalesce(try_cast(d as text), '') || try_cast(m as varchar(3)) || cast(tm as text)) AS k FROM t",
        // A || inside a COALESCE (rolled back when one of its parts is NULL), nested ||, literals only.
        "SELECT i, md5(coalesce(s || cast(i as varchar), 'none') || ('-' || (coalesce(cast(b as varchar), 'nb') || cast(i as varchar))) || '') AS k, " +
        "md5('' || '') AS e, md5('a' || 'é' || '日本') AS u FROM t",
        // Parts the buffer does not format (an interval, a function) are evaluated and copied.
        "SELECT i, md5(cast(ts - TIMESTAMP '2000-01-01 00:00:00' as varchar) || '-' || upper(s) || " +
        "cast(cast(l as timestamp) as varchar)) AS k FROM t",
        // CONCAT_WS's buffer now formats timestamps, times and decimals too.
        "SELECT i, concat_ws('-', cast(ts as varchar), try_cast(tm as varchar), cast(m as varchar), cast(w as varchar)) AS j, " +
        "md5(concat_ws('|', cast(ts as text), cast(w as text))) AS k FROM t",
    };

    private static CompiledQuery Compile(string query, bool fused, SqlDialect dialect)
    {
        var saved = (BuiltinScalarFunctions.FusedMd5Concat, SqlDialectMode.Dialect);
        BuiltinScalarFunctions.FusedMd5Concat = fused;
        SqlDialectMode.Dialect = dialect;
        try
        {
            var resolver = new Resolver(new Catalog());
            resolver.Resolve(Parser.ParseStatement(Ddl));
            var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
            return PlanToCircuit.Compile(plan);
        }
        finally
        {
            (BuiltinScalarFunctions.FusedMd5Concat, SqlDialectMode.Dialect) = saved;
        }
    }

    private static readonly object?[] Ints = [null, 0, -1, 42, int.MinValue, int.MaxValue];
    private static readonly object?[] Longs = [null, 0L, -1L, long.MinValue / 1_000_000, 1234567890123L, 1_700_000_000_000L];
    private static readonly object?[] Doubles =
        [null, 0.0, -0.0, 0.1, 0.1 + 0.2, 1e21, 1e-7, 1e300, -2.5e-8, double.Epsilon, double.NaN, double.NegativeInfinity, 1.0 / 3];
    private static readonly object?[] Reals = [null, 0f, -0f, 1.5f, 0.1f, float.NegativeInfinity, float.NaN, 3.4028235E+38f, 1e-7f];
    private static readonly object?[] Bools = [null, true, false];
    private static readonly object?[] Dates = [null, new Date32(0), new Date32(-719162), new Date32(2932896), new Date32(20000), new Date32(-1)];
    private static readonly object?[] Strings = [null, "", "a", "héllo wörld", "x-y", "日本語", "😀 emoji", "_dbt_utils_surrogate_key_null_"];
    private static readonly object?[] Stamps =
    [
        null,
        Timestamp.Parse("2026-05-04 12:30:45.5"),
        Timestamp.Parse("2026-05-04 12:30:40"),          // a seconds field ending in 0 must keep it
        Timestamp.Parse("2000-01-01 00:00:00"),          // every field zero
        Timestamp.Parse("2015-07-21 10:00:00.000001"),
        Timestamp.Parse("2015-07-21 10:00:00.123456"),
        Timestamp.Parse("2015-07-21 10:00:00.1200"),
        Timestamp.Parse("0001-01-01 00:00:00"),
        Timestamp.Parse("9999-12-31 23:59:59.999999"),
        new Timestamp(-1),                               // before the epoch
        new Timestamp(-86_400_000_001),
    ];
    private static readonly object?[] Times =
        [null, new Time64(0), new Time64(1), new Time64(45_000_500_000), new Time64(86_399_999_999), new Time64(36_000_000_000)];
    private static readonly object?[] Decimals = [null, "0", "1.25", "-0.10", "-0.01", "123.40", "99999999.99"];
    private static readonly object?[] Wides =
        [null, "0", "0.0000000001", "-1234567890123456789012345678.1234567890", "1.5000000000", "9999999999999999999999999999.9999999999"];

    private static void Fill(CompiledQuery q, int rows)
    {
        var rng = new Random(11);
        object? Pick(object?[] from) => from[rng.Next(from.Length)];
        for (var k = 0; k < rows; k++)
        {
            q.Table("t").Insert(k, Pick(Longs), Pick(Doubles), Pick(Reals), Pick(Bools), Pick(Dates), Pick(Strings),
                Pick(Stamps), Pick(Times), Pick(Decimals), Pick(Wides));
        }
    }

    [Theory]
    [MemberData(nameof(Queries))]
    public void Fused_md5_matches_the_string_path(string query)
    {
        foreach (var dialect in new[] { SqlDialect.Default, SqlDialect.Feldera })
        {
            var plain = Compile(query, fused: false, dialect);
            var fused = Compile(query, fused: true, dialect);
            Fill(plain, 1500);
            Fill(fused, 1500);
            plain.Step();
            fused.Step();
            Assert.Equal(1500, plain.Current.Count);
            Assert.Equal(plain.Current, fused.Current);
        }
    }

    // One row against an independently computed digest, so both arms are anchored to the text they hash.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void The_digest_is_md5_of_the_joined_text(bool fused)
    {
        var q = Compile("SELECT " + Key("i", "ts", "m", "s", "tm") + " AS k FROM t", fused, SqlDialect.Feldera);
        q.Table("t").Insert(7, null, null, null, null, null, null, Timestamp.Parse("2015-07-21 10:00:00.120"), null, "-0.10", null);
        q.Step();
        var expected = Hex(
            "7-2015-07-21 10:00:00.12--0.10-_dbt_utils_surrogate_key_null_-_dbt_utils_surrogate_key_null_"u8);
        Assert.Equal(expected, ((Utf8String)Assert.Single(q.Current).Key[0]!).ToStringDecoded());
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Security", "CA5351", Justification = "SQL MD5() under test.")]
    private static string Hex(ReadOnlySpan<byte> text) => Convert.ToHexStringLower(MD5.HashData(text));

    // A || under COALESCE whose first part is NULL writes its later parts before it is found NULL; they
    // must be rolled back before COALESCE's fallback is written.
    [Fact]
    public void A_null_chain_under_coalesce_leaves_no_text()
    {
        foreach (var fused in new[] { false, true })
        {
            var q = Compile("SELECT md5(coalesce(s || cast(i as varchar), 'none') || '-') AS k FROM t", fused, SqlDialect.Default);
            q.Table("t").Insert(5, null, null, null, null, null, null, null, null, null, null);
            q.Step();
            Assert.Equal(Hex("none-"u8), ((Utf8String)Assert.Single(q.Current).Key[0]!).ToStringDecoded());
        }
    }

    [Fact]
    public void A_null_part_of_a_bare_chain_is_a_null_digest()
    {
        foreach (var fused in new[] { false, true })
        {
            var q = Compile("SELECT md5(cast(i as varchar) || '-' || s) AS k FROM t", fused, SqlDialect.Default);
            q.Table("t").Insert(1, null, null, null, null, null, null, null, null, null, null);
            q.Step();
            Assert.Null(Assert.Single(q.Current).Key[0]);
        }
    }

    // An out-of-range timestamp: TRY_CAST is NULL (COALESCE then takes its fallback) in both forms, and a
    // plain CAST throws in both.
    [Fact]
    public void An_unformattable_timestamp_fails_alike()
    {
        var huge = new Timestamp(long.MaxValue / 10);
        foreach (var fused in new[] { false, true })
        {
            var q = Compile("SELECT md5(coalesce(try_cast(ts as varchar), 'bad') || '-' || 'x') AS k FROM t", fused, SqlDialect.Default);
            // Ingest rejects a TIMESTAMP past 9999-12-31 (docs/design-data-errors.md); pushed unchecked to
            // pin the formatter's own range check, which stays as defence in depth.
            q.Table("t").PushDecoded([([1, null, null, null, null, null, null, huge, null, null, null], 1)]);
            q.Step();
            var expected = Hex("bad-x"u8);
            Assert.Equal(expected, ((Utf8String)Assert.Single(q.Current).Key[0]!).ToStringDecoded());

            var strict = Compile("SELECT md5(cast(ts as varchar) || '-' || 'x') AS k FROM t", fused, SqlDialect.Default);
            strict.Table("t").PushDecoded([([1, null, null, null, null, null, null, huge, null, null, null], 1)]);
            // Past 9999-12-31: the range check's clean OverflowException (docs/design-data-errors.md),
            // no longer the BCL's ArgumentOutOfRangeException.
            Assert.Throws<OverflowException>(() => strict.Step());

            // Every part is evaluated, as the string path evaluates its argument array: a NULL part before
            // a failing one does not hide the failure.
            var after = Compile("SELECT md5(s || '-' || cast(ts as varchar)) AS k FROM t", fused, SqlDialect.Default);
            after.Table("t").PushDecoded([([1, null, null, null, null, null, null, huge, null, null, null], 1)]);
            Assert.Throws<OverflowException>(() => after.Step());
        }
    }

    // The counter: bytes the surrogate-key expression allocates per row. Fused, only the digest (a
    // Utf8String and its 32-byte array); the string path allocates each cast's string, its UTF-8 copy, the
    // argument array and the joined string. A form that falls back to the string path fails the bound.
    // (The string path once evaluated each COALESCE argument twice, so its bytes doubled; it allocates
    // ~5× the fused path now.)
    [Fact]
    public void The_fused_key_allocates_only_its_digest()
    {
        var plainBytes = BytesPerRow(fused: false);
        var fusedBytes = BytesPerRow(fused: true);
        Console.WriteLine($"MD5CONCAT plain={plainBytes:F1} B/row fused={fusedBytes:F1} B/row");
        Assert.True(fusedBytes <= 96, $"fused {fusedBytes:F1} B/row");
        Assert.True(fusedBytes * 4 < plainBytes, $"fused {fusedBytes:F1} B/row, string path {plainBytes:F1} B/row");
    }

    private static double BytesPerRow(bool fused)
    {
        var saved = BuiltinScalarFunctions.FusedMd5Concat;
        BuiltinScalarFunctions.FusedMd5Concat = fused;
        Func<IReadOnlyList<object?>, object?> eval;
        try
        {
            var resolver = new Resolver(new Catalog());
            resolver.Resolve(Parser.ParseStatement(Ddl));
            var plan = (ProjectPlan)((SelectPlan)resolver.Resolve(
                Parser.ParseStatement("SELECT " + Key("l", "ts") + " AS k FROM t"))).Query;
            eval = ExpressionCompiler.CompileScalar(plan.Projections[0].Expression);
        }
        finally
        {
            BuiltinScalarFunctions.FusedMd5Concat = saved;
        }

        const int n = 20_000;
        var rows = new object?[n][];
        for (var k = 0; k < n; k++)
        {
            rows[k] = [k, 1_000_000L + k, null, null, null, null, null, new Timestamp(1_437_000_000_000_000L + (k * 1_234_567L)), null, null, null];
        }

        for (var k = 0; k < 100; k++)
        {
            _ = eval(rows[k]); // JIT
        }

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var k = 0; k < n; k++)
        {
            _ = eval(rows[k]);
        }

        return (double)(GC.GetAllocatedBytesForCurrentThread() - before) / n;
    }
}
