// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Numerics;
using Clast.DatabaseDecimal;
using Clast.DatabaseDecimal.Text;
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Regression tests for <c>CAST(DECIMAL AS DOUBLE / REAL)</c>. The cast must
/// preserve the fractional digits (<c>CAST(60.7834 AS DOUBLE)</c> → 60.7834),
/// not drop them by rescaling the mantissa to scale 0. This was the root cause
/// of the ivm-bench <c>trade_volume_stats</c> / <c>broker_performance</c>
/// divergence: every <c>avg_*</c> column is
/// <c>CAST(SUM(DECIMAL(38,4)) AS DOUBLE) / COUNT(col)</c>, and the truncating
/// cast made all of them wrong while the pure-DOUBLE columns matched Feldera.
/// The value is the DOUBLE or REAL nearest the decimal's, rounded once; dividing
/// a mantissa past 2^53 after converting it to a double rounded twice, and a REAL
/// rounded that quotient again. <see cref="SqlDialect.Feldera"/> keeps the
/// division, which is Feldera's.
/// </summary>
public class DecimalToDoubleCastTests
{
    private static CompiledQuery Compile(string[] ddl, string query)
    {
        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        foreach (var s in ddl)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
        return PlanToCircuit.Compile(plan);
    }

    private static Decimal128 D(string text, int precision, int scale) =>
        DecimalText.ParseDecimal128(text, DecimalType.Numeric(precision, scale));

    // ---- Structural expression path (PlanToCircuit) ----

    [Fact]
    public void Cast_DecimalToDouble_PreservesFraction()
    {
        var q = Compile(
            ["CREATE TABLE t (v DECIMAL(10, 4) NOT NULL)"],
            "SELECT CAST(v AS DOUBLE) FROM t");
        q.Table("t").Insert("60.7834");
        q.Step();

        Assert.Equal(1, q.WeightOf(60.7834).Value);
    }

    [Fact]
    public void Cast_DecimalToDouble_NegativeFraction()
    {
        var q = Compile(
            ["CREATE TABLE t (v DECIMAL(10, 4) NOT NULL)"],
            "SELECT CAST(v AS DOUBLE) FROM t");
        q.Table("t").Insert("-12.3456");
        q.Step();

        Assert.Equal(1, q.WeightOf(-12.3456).Value);
    }

    [Fact]
    public void Cast_DecimalToReal_PreservesFraction()
    {
        var q = Compile(
            ["CREATE TABLE t (v DECIMAL(10, 4) NOT NULL)"],
            "SELECT CAST(v AS REAL) FROM t");
        q.Table("t").Insert("2.7500");
        q.Step();

        Assert.Equal(1, q.WeightOf(2.75f).Value);
    }

    [Fact]
    public void Cast_DecimalToBigint_StillTruncatesFraction()
    {
        // Integer targets keep the fraction-dropping behavior (unchanged).
        var q = Compile(
            ["CREATE TABLE t (v DECIMAL(10, 4) NOT NULL)"],
            "SELECT CAST(v AS BIGINT) FROM t");
        q.Table("t").Insert("60.7834");
        q.Step();

        Assert.Equal(1, q.WeightOf(61L).Value);
    }

    [Fact]
    public void AvgViaDecimalSumCastToDouble_MatchesExactAverage()
    {
        // The exact ivm-bench shape:
        //   ROUND(CAST(SUM(CAST(ROUND(fee,4) AS DECIMAL(38,4))) AS DOUBLE)
        //         / NULLIF(COUNT(fee), 0), 4)
        var q = Compile(
            ["CREATE TABLE trades (broker INT NOT NULL, fee DOUBLE PRECISION)"],
            @"SELECT broker,
                     ROUND(CAST(SUM(CAST(ROUND(fee, 4) AS DECIMAL(38,4))) AS DOUBLE)
                           / NULLIF(COUNT(fee), 0), 4) AS avg_fee
              FROM trades GROUP BY broker");

        // fees 12.3456, 20.5, NULL, 30.9999 → sum 63.8455, count 3
        //   avg = 63.8455 / 3 = 21.281833... → ROUND 4 = 21.2818
        q.Table("trades").Insert(1, 12.3456);
        q.Table("trades").Insert(1, 20.5);
        q.Table("trades").Insert(1, (object?)null);
        q.Table("trades").Insert(1, 30.9999);
        q.Step();

        Assert.Equal(1, q.WeightOf(1, 21.2818).Value);
    }

    // ---- Typed expression path (TypedExpressionCompiler) ----

    [Fact]
    public void Typed_Cast_DecimalToDouble_PreservesFraction()
    {
        var schema = new Schema([new SchemaColumn("v", new SqlDecimalType(10, 4, false))]);
        var rowType = TypedRowEmitter.EmitRowType(schema)!;
        var factory = TypedRowEmitter.BuildBoxedFactory(schema)!;

        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        resolver.Resolve(Parser.ParseStatement("CREATE TABLE t (v DECIMAL(10,4) NOT NULL)"));
        var plan = (SelectPlan)resolver.Resolve(
            Parser.ParseStatement("SELECT CAST(v AS DOUBLE) FROM t"));
        var expr = ((ProjectPlan)plan.Query).Projections[0].Expression;

        var del = TypedExpressionCompiler.TryCompile(expr, rowType);
        Assert.NotNull(del);

        var row = factory(new object?[] { D("60.7834", 10, 4) });
        Assert.Equal(60.7834, (double)del!.DynamicInvoke(row)!, 6);
    }

    // ---- Rounded once ----

    public enum CastPath
    {
        Typed,
        Structural,
        Program,
    }

    /// <summary>A DECIMAL(18,4) past 2^53 as a DOUBLE, and a DECIMAL(18,9) whose nearest DOUBLE is a
    /// REAL tie as a REAL: the value nearest the decimal's on both compilers and in a program, and
    /// under <see cref="SqlDialect.Feldera"/> the mantissa divided by 10^scale, as Feldera computes it.</summary>
    [Theory]
    [InlineData(CastPath.Typed, SqlDialect.Default, 53916259696419.8, 16777218f)]
    [InlineData(CastPath.Structural, SqlDialect.Default, 53916259696419.8, 16777218f)]
    [InlineData(CastPath.Program, SqlDialect.Default, 53916259696419.8, 16777218f)]
    [InlineData(CastPath.Typed, SqlDialect.Feldera, 53916259696419.805, 16777216f)]
    [InlineData(CastPath.Structural, SqlDialect.Feldera, 53916259696419.805, 16777216f)]
    [InlineData(CastPath.Program, SqlDialect.Feldera, 53916259696419.805, 16777216f)]
    public void Cast_DecimalToDoubleOrReal_RoundsOnce(CastPath path, SqlDialect dialect, double asDouble, float asReal)
    {
        string[] ddl = ["CREATE TABLE t (v DECIMAL(18, 4) NOT NULL, w DECIMAL(18, 9) NOT NULL)"];
        const string Query = "SELECT CAST(v AS DOUBLE) AS d, CAST(w AS REAL) AS r FROM t";
        object?[] row = ["53916259696419.7995", "16777217.000000001"];
        object?[] cells;
        if (path == CastPath.Program)
        {
            var program = SqlProgram.Compile([.. ddl, "CREATE VIEW v AS " + Query], new HashSet<string>(StringComparer.Ordinal) { "v" }, dialect: dialect);
            program.Table("t").Insert(row);
            program.Step();
            cells = [.. Assert.Single(program.Outputs["v"].CurrentView).Key];
        }
        else
        {
            var prior = SqlDialectMode.Dialect;
            SqlDialectMode.Dialect = dialect;
            LogicalPlan plan;
            try
            {
                var resolver = new Resolver(new Catalog());
                resolver.Resolve(Parser.ParseStatement(ddl[0]));
                plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(Query))).Query;
            }
            finally
            {
                SqlDialectMode.Dialect = prior;
            }

            var q = PlanToCircuit.Compile(plan, options: new CompileOptions { ShareArrangements = path == CastPath.Structural });
            q.Table("t").Insert(row);
            q.Step();
            cells = [.. Assert.Single(q.Current).Key];
        }

        Assert.Equal(asDouble, Assert.IsType<double>(cells[0]));
        Assert.Equal(asReal, Assert.IsType<float>(cells[1]));
    }

    /// <summary>Mantissas of every length up to 38 digits at every scale, and the edges of the fast
    /// paths: the result is the DOUBLE nearest the decimal's value, ties to even.</summary>
    [Fact]
    public void ToDouble_IsTheNearestDouble()
    {
        foreach (var (m, s) in Decimals())
        {
            var d = DecimalRuntime.ToDouble(new Decimal128(m), s);
            AssertNearest(m, s, Exact(d), Exact(Math.BitDecrement(d)), Exact(Math.BitIncrement(d)), $"{m}E-{s} as DOUBLE: {d:R}");
        }
    }

    /// <summary>The same for REAL: the REAL nearest the decimal's value, not the REAL nearest its DOUBLE.</summary>
    [Fact]
    public void ToSingle_IsTheNearestReal()
    {
        foreach (var (m, s) in Decimals())
        {
            var f = DecimalRuntime.ToSingle(new Decimal128(m), s);
            AssertNearest(m, s, Exact(f), Exact(MathF.BitDecrement(f)), Exact(MathF.BitIncrement(f)), $"{m}E-{s} as REAL: {f:R}");
        }
    }

    private static IEnumerable<(Int128 Mantissa, int Scale)> Decimals()
    {
        Int128[] edges =
        [
            0, 1, 9, (1L << 24) - 1, 1L << 24, (1L << 24) + 1, (1L << 53) - 1, 1L << 53, (1L << 53) + 1,
            539162596964197995, 16777217000000001, Int128.Parse(new string('9', 38), System.Globalization.CultureInfo.InvariantCulture),
        ];
        foreach (var m in edges)
        {
            foreach (var s in new[] { 0, 1, 4, 9, 10, 11, 22, 23, 38 })
            {
                yield return (m, s);
                yield return (-m, s);
            }
        }

        var random = new Random(116);
        for (var i = 0; i < 20_000; i++)
        {
            var digits = random.Next(1, 39);
            var text = new char[digits];
            for (var j = 0; j < digits; j++)
            {
                text[j] = (char)('0' + random.Next(j == 0 ? 1 : 0, 10));
            }

            var m = Int128.Parse(text, System.Globalization.CultureInfo.InvariantCulture);
            yield return (random.Next(2) == 0 ? m : -m, random.Next(0, 39));
        }
    }

    /// <summary>A finite DOUBLE or REAL as an exact binary fraction, mantissa · 2^exponent.</summary>
    private static (BigInteger Mantissa, int Exponent) Exact(double d)
    {
        var bits = BitConverter.DoubleToInt64Bits(d);
        var biased = (int)((bits >> 52) & 0x7FF);
        BigInteger mantissa = biased == 0 ? bits & 0xF_FFFF_FFFF_FFFF : (bits & 0xF_FFFF_FFFF_FFFF) | (1L << 52);
        return (bits < 0 ? -mantissa : mantissa, (biased == 0 ? 1 : biased) - 1075);
    }

    private static (BigInteger Mantissa, int Exponent) Exact(float f)
    {
        var bits = BitConverter.SingleToInt32Bits(f);
        var biased = (bits >> 23) & 0xFF;
        BigInteger mantissa = biased == 0 ? bits & 0x7F_FFFF : (bits & 0x7F_FFFF) | (1 << 23);
        return (bits < 0 ? -mantissa : mantissa, (biased == 0 ? 1 : biased) - 150);
    }

    /// <summary>The candidate is no farther from <c>m · 10^-s</c> than either neighbour, and on a tie
    /// its mantissa is even; distances are compared exactly, scaled by <c>10^s · 2^1100</c>.</summary>
    private static void AssertNearest(
        Int128 m, int s,
        (BigInteger Mantissa, int Exponent) candidate,
        (BigInteger Mantissa, int Exponent) below,
        (BigInteger Mantissa, int Exponent) above,
        string what)
    {
        var target = (BigInteger)m << 1100;
        var tens = BigInteger.Pow(10, s);
        BigInteger Distance((BigInteger Mantissa, int Exponent) v) =>
            BigInteger.Abs((v.Mantissa * tens << (v.Exponent + 1100)) - target);

        var c = Distance(candidate);
        var b = Distance(below);
        var a = Distance(above);
        Assert.True(c <= b && c <= a, what);
        if (c == b || c == a)
        {
            Assert.True(candidate.Mantissa.IsEven, what + " (a tie goes to the even mantissa)");
        }
    }
}
