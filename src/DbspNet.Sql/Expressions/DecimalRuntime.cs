// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Clast.DatabaseDecimal;
using Clast.DatabaseDecimal.Arithmetic;
using Clast.DatabaseDecimal.Text;
using Clast.DatabaseDecimal.Values;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Expressions;

/// <summary>
/// Runtime helpers invoked from compiled expression trees for
/// <see cref="Decimal128"/> arithmetic and comparison. Wraps the
/// <c>Clast.DatabaseDecimal</c> kernels so the expression compiler can resolve a
/// single <see cref="System.Reflection.MethodInfo"/> per operation rather
/// than juggling overload selection at code-emit time.
/// </summary>
/// <remarks>
/// All decimal arithmetic in DbspNet flows through these — operand and
/// result <see cref="DecimalType"/> are baked in as constants at compile
/// time, so the kernels see fixed scales and the runtime path is a simple
/// integer-arithmetic dispatch.
/// </remarks>
internal static class DecimalRuntime
{
    public static Decimal128 Add(Decimal128 left, DecimalType lt, Decimal128 right, DecimalType rt, DecimalType result) =>
        AddKernel.Add(left, lt, right, rt, result);

    public static Decimal128 Subtract(Decimal128 left, DecimalType lt, Decimal128 right, DecimalType rt, DecimalType result) =>
        AddKernel.Subtract(left, lt, right, rt, result);

    public static Decimal128 Multiply(Decimal128 left, DecimalType lt, Decimal128 right, DecimalType rt, DecimalType result) =>
        MultiplyKernel.Multiply(left, lt, right, rt, result);

    public static Decimal128 Divide(Decimal128 left, DecimalType lt, Decimal128 right, DecimalType rt, DecimalType result) =>
        DivideKernel.Divide(left, lt, right, rt, result);

    /// <summary>
    /// <see cref="Divide"/> with the quotient cut to the result scale <b>toward zero</b>
    /// (<see cref="SqlDialect.Feldera"/>; Clast.DatabaseDecimal has no such rounding
    /// mode). The prescale goes on whichever operand keeps it exact, so the one
    /// <see cref="Int128"/> division is the only place digits drop. That division
    /// truncates, and it throws <see cref="DivideByZeroException"/> on a zero divisor as
    /// the kernel does. A quotient wider than the result precision throws
    /// <see cref="OverflowException"/>, as the kernel's default does.
    /// </summary>
    public static Decimal128 DivideTowardZero(Decimal128 left, DecimalType lt, Decimal128 right, DecimalType rt, DecimalType result)
    {
        int prescale = result.Scale - lt.Scale + rt.Scale;
        Int128 dividend = left.Mantissa;
        Int128 divisor = right.Mantissa;
        if (prescale > 0)
        {
            dividend = ScaleHelper.Rescale128(dividend, 0, prescale); // exact (checked) upscale
        }
        else if (prescale < 0)
        {
            divisor = ScaleHelper.Rescale128(divisor, 0, -prescale);
        }

        var quotient = dividend / divisor;
        DecimalRange.Validate(quotient, result);
        return new Decimal128(quotient);
    }

    /// <summary>Unary minus. Exact at the operand's own precision and scale: the range of a
    /// <c>DECIMAL(p,s)</c> is symmetric, so the result type is the operand type.</summary>
    public static Decimal128 Negate(Decimal128 value) => new(-value.Mantissa);

    public static Decimal128 Modulus(Decimal128 left, DecimalType lt, Decimal128 right, DecimalType rt, DecimalType result) =>
        ModulusKernel.Modulus(left, lt, right, rt, result);

    /// <summary>
    /// Compare two decimals, rescaling to their common scale first. Returns
    /// negative / zero / positive following <see cref="IComparable.CompareTo"/>
    /// semantics.
    /// </summary>
    public static int Compare(Decimal128 left, DecimalType lt, Decimal128 right, DecimalType rt)
    {
        var commonScale = Math.Max(lt.Scale, rt.Scale);
        var l = ScaleHelper.Rescale128(left.Mantissa, lt.Scale, commonScale);
        var r = ScaleHelper.Rescale128(right.Mantissa, rt.Scale, commonScale);
        return l.CompareTo(r);
    }

    /// <summary>
    /// Promote a <see cref="long"/> to <see cref="Decimal128"/> at scale 0.
    /// Used when an integer operand appears in decimal arithmetic.
    /// </summary>
    public static Decimal128 FromInt64(long value) => new(value);

    /// <summary>Promote an <see cref="int"/> to <see cref="Decimal128"/> at scale 0.</summary>
    public static Decimal128 FromInt32(int value) => new(value);

    /// <summary>
    /// Convert a floating-point value to <see cref="Decimal128"/> at
    /// <paramref name="type"/>'s scale — <c>CAST(DOUBLE/REAL AS DECIMAL(p, s))</c>.
    /// Scales by <c>10^s</c> and rounds half away from zero to the mantissa. Only the source
    /// double's ~15–16 significant digits are preserved (a double never held more), the
    /// same lossy contract as Spark / DuckDB / Feldera. NaN / Infinity throw.
    /// </summary>
    public static Decimal128 FromDouble(double value, DecimalType type)
    {
        var scaled = Math.Round(value * Math.Pow(10, type.Scale), MidpointRounding.AwayFromZero);
        var result = new Decimal128(checked((Int128)scaled));
        DecimalRange.Validate(result.Mantissa, type);
        return result;
    }

    public static Decimal128 RescaleChecked(Decimal128 value, int sourceScale, DecimalType target)
    {
        // Widen before scaling so overflow cannot wrap into a valid mantissa.
        var wide = ScaleHelper.Widen128To256(value.Mantissa, sourceScale, target.Scale, DecimalRounding.HalfUp);
        DecimalRange.Validate(wide, target);
        return NarrowToDecimal128(wide);
    }

    /// <summary>
    /// Convert a <see cref="Decimal128"/> to <see cref="double"/> at
    /// <paramref name="scale"/> — <c>CAST(DECIMAL(p, s) AS DOUBLE)</c>: the
    /// double nearest the decimal's value, ties to even, rounded once, as
    /// PostgreSQL and DuckDB convert it. <c>CAST(60.7834 AS DOUBLE)</c> is
    /// <c>60.7834</c>. Only the double's ~15–16 significant digits survive (a
    /// 38-digit decimal never fit). A mantissa past 2^53 is not rounded to a
    /// double and then divided, which rounds twice:
    /// <c>CAST(53916259696419.7995 AS DOUBLE)</c> is 53916259696419.8, not
    /// 53916259696419.805. <see cref="SqlDialect.Feldera"/> divides
    /// (<see cref="ToDoubleByDivision"/>).
    /// </summary>
    public static double ToDouble(Decimal128 value, int scale)
    {
        var m = value.Mantissa;

        // Both exact doubles (|m| <= 2^53, 10^s <= 10^22): one division, one rounding.
        if (scale <= 22 && m >= -(1L << 53) && m <= 1L << 53)
        {
            return (long)m / DoublePowersOfTen[scale];
        }

        // Otherwise the decimal's digits, which parsing rounds once (IEEE 754).
        Span<char> text = stackalloc char[ScientificLength];
        return double.Parse(Scientific(m, scale, text), System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// <c>CAST(DECIMAL(p, s) AS REAL)</c>: the REAL nearest the decimal's value,
    /// ties to even, rounded once. Not through <see cref="ToDouble"/>, which would
    /// round twice: <c>16777217.000000001</c> is 16777218, where the DOUBLE
    /// 16777217 is a tie that rounds to 16777216. <see cref="SqlDialect.Feldera"/>
    /// rounds <see cref="ToDoubleByDivision"/> to a REAL.
    /// </summary>
    public static float ToSingle(Decimal128 value, int scale)
    {
        var m = value.Mantissa;

        // Both exact REALs (|m| <= 2^24, 10^s <= 10^10): one division, one rounding.
        if (scale <= 10 && m >= -(1 << 24) && m <= 1 << 24)
        {
            return (int)m / SinglePowersOfTen[scale];
        }

        Span<char> text = stackalloc char[ScientificLength];
        return float.Parse(Scientific(m, scale, text), System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// <c>CAST(DECIMAL(p, s) AS DOUBLE)</c> as Feldera computes it
    /// (<see cref="SqlDialect.Feldera"/>; the <c>fxp</c> crate): the mantissa as a
    /// double divided by <c>10^s</c> as a double. Past 2^53 that rounds twice; a
    /// REAL rounds this quotient once more.
    /// </summary>
    public static double ToDoubleByDivision(Decimal128 value, int scale) =>
        (double)value.Mantissa / Math.Pow(10, scale);

    /// <summary>A sign, 39 digits, <c>E-</c> and two digits.</summary>
    private const int ScientificLength = 48;

    /// <summary><paramref name="mantissa"/><c>E-</c><paramref name="scale"/>, in <paramref name="buffer"/>.</summary>
    private static ReadOnlySpan<char> Scientific(Int128 mantissa, int scale, Span<char> buffer)
    {
        mantissa.TryFormat(buffer, out var n, default, System.Globalization.CultureInfo.InvariantCulture);
        buffer[n++] = 'E';
        buffer[n++] = '-';
        scale.TryFormat(buffer[n..], out var k, default, System.Globalization.CultureInfo.InvariantCulture);
        return buffer[..(n + k)];
    }

    /// <summary>10^0 … 10^22, each an exact double.</summary>
    private static readonly double[] DoublePowersOfTen =
    [
        1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
    ];

    /// <summary>10^0 … 10^10, each an exact REAL.</summary>
    private static readonly float[] SinglePowersOfTen = [1e0f, 1e1f, 1e2f, 1e3f, 1e4f, 1e5f, 1e6f, 1e7f, 1e8f, 1e9f, 1e10f];

    /// <summary>DECIMAL → VARCHAR formatted straight to UTF-8 bytes; no intermediate string.</summary>
    public static Utf8String ToUtf8(Decimal128 value, DecimalType type)
    {
        Span<byte> buf = stackalloc byte[DecimalText.MaxFormattedLength(type)];
        return DecimalText.TryFormat(value, type, buf, out var n)
            ? Utf8String.FromBytes(buf[..n].ToArray())
            : Utf8String.Of(DecimalText.Format(value, type));
    }

    public static int ToInt32(Decimal128 value, int scale) =>
        checked((int)ScaleHelper.Rescale128(value.Mantissa, scale, 0, DecimalRounding.HalfUp));

    public static long ToInt64(Decimal128 value, int scale) =>
        checked((long)ScaleHelper.Rescale128(value.Mantissa, scale, 0, DecimalRounding.HalfUp));

    /// <summary>
    /// Narrow a <see cref="Int256"/> SUM accumulator back to <see cref="Decimal128"/>.
    /// Throws <see cref="OverflowException"/> if the accumulator's upper 128
    /// bits aren't a sign-extension of the lower bits — i.e. the running
    /// total exceeded the result type's <see cref="Int128"/> capacity. Used
    /// at the boundary between SUM/AVG state (Int256, no silent wrap on per-row
    /// multiply) and Decimal128 output values.
    /// </summary>
    public static Decimal128 NarrowToDecimal128(Int256 value)
    {
        var narrowed = (Int128)value;
        if ((Int256)narrowed != value)
        {
            throw new OverflowException(
                "decimal SUM/AVG result exceeds Decimal128 (Int128) range");
        }

        return new Decimal128(narrowed);
    }

    /// <summary>
    /// Narrow a DECIMAL <c>SUM</c>'s <see cref="Int256"/> accumulator to its result type,
    /// DECIMAL(<paramref name="precision"/>, <paramref name="scale"/>), which is the argument's
    /// (as in Feldera, whose wider accumulator is cast back to the argument's type and fails if the
    /// sum doesn't fit). A sum of more than <paramref name="precision"/> digits throws
    /// <see cref="OverflowException"/>; only checking the Int128 range let a 39-digit sum out as a
    /// DECIMAL(38,0), and a 5-digit one as a DECIMAL(4,2).
    /// </summary>
    public static Decimal128 NarrowSumToDecimal(Int256 value, int precision, int scale)
    {
        var narrowed = (Int128)value;
        if ((Int256)narrowed != value || Int128.Abs(narrowed) >= Pow10[precision])
        {
            throw new OverflowException($"The result does not fit NUMERIC({precision},{scale}).");
        }

        return new Decimal128(narrowed);
    }

    // 10^0 .. 10^38: every power a DECIMAL precision needs. 10^38 < Int128.MaxValue.
    private static readonly Int128[] Pow10 = BuildPow10();

    private static Int128[] BuildPow10()
    {
        var p = new Int128[39];
        p[0] = 1;
        for (var i = 1; i < p.Length; i++)
        {
            p[i] = p[i - 1] * 10;
        }

        return p;
    }

    /// <summary>
    /// <c>ABS</c> on a fixed-point decimal: just absolute the mantissa. The
    /// type's precision and scale are unchanged.
    /// </summary>
    public static Decimal128 Abs(Decimal128 v) => new(Int128.Abs(v.Mantissa));

    /// <summary>
    /// <c>SIGN</c> on a fixed-point decimal: -1, 0 or 1 in the argument's own type
    /// (Calcite types SIGN by its argument; Feldera's <c>sign_SqlDecimal</c> converts
    /// the sign back to <c>SqlDecimal&lt;P, S&gt;</c>). A DECIMAL(p, p) cannot hold 1,
    /// so a nonzero argument there throws <see cref="OverflowException"/>, where
    /// Feldera's conversion panics.
    /// </summary>
    public static Decimal128 Sign(Decimal128 v, byte precision, byte scale)
    {
        if (v.Mantissa == Int128.Zero)
        {
            return v;
        }

        if (scale >= precision)
        {
            throw new OverflowException(
                $"SIGN: 1 does not fit DECIMAL({precision}, {scale})");
        }

        Int128 one = Int128.One;
        for (var i = 0; i < scale; i++)
        {
            one *= 10;
        }

        return new Decimal128(v.Mantissa < Int128.Zero ? -one : one);
    }

    /// <summary>
    /// <paramref name="v"/>, or an <see cref="OverflowException"/> if it has more than
    /// <paramref name="precision"/> digits. FLOOR, CEIL and ROUND keep their argument's type, and
    /// rounding can carry into a new digit (<c>CEIL(99.5)</c> in DECIMAL(3,1), <c>ROUND</c> of 38
    /// nines to tens): that is an overflow, as any arithmetic past the type is.
    /// </summary>
    public static Decimal128 CheckPrecision(Decimal128 v, int precision) =>
        Int128.Abs(v.Mantissa) < Pow10[precision]
            ? v
            : throw new OverflowException($"The result does not fit NUMERIC({precision}).");

    /// <summary>
    /// <c>FLOOR</c> rounded toward −∞. Result has the same type (precision /
    /// scale) as input — fractional digits become zeros, e.g.
    /// <c>FLOOR(1.75)</c> at scale 2 → <c>1.00</c>.
    /// </summary>
    public static Decimal128 Floor(Decimal128 v, byte scale)
    {
        if (scale == 0)
        {
            return v;
        }

        var pow = ScaleHelper.Rescale128(Int128.One, 0, scale);
        var quotient = v.Mantissa / pow;
        var remainder = v.Mantissa % pow;
        if (remainder == Int128.Zero)
        {
            return v;
        }

        // Integer division truncates toward zero. For positive numbers
        // truncation == floor; for negative with a fraction we have to
        // step one further down to round toward −∞.
        var floorMantissa = v.Mantissa >= 0
            ? quotient * pow
            : (quotient - Int128.One) * pow;
        return new Decimal128(floorMantissa);
    }

    /// <summary><c>CEIL</c> rounded toward +∞. See <see cref="Floor"/>.</summary>
    public static Decimal128 Ceil(Decimal128 v, byte scale)
    {
        if (scale == 0)
        {
            return v;
        }

        var pow = ScaleHelper.Rescale128(Int128.One, 0, scale);
        var quotient = v.Mantissa / pow;
        var remainder = v.Mantissa % pow;
        if (remainder == Int128.Zero)
        {
            return v;
        }

        var ceilMantissa = v.Mantissa >= 0
            ? (quotient + Int128.One) * pow
            : quotient * pow;
        return new Decimal128(ceilMantissa);
    }

    /// <summary>
    /// <c>ROUND</c> to <paramref name="digits"/> decimal places, rounding half
    /// away from zero (<c>ROUND(2.5) = 3</c>, <c>ROUND(-2.5) = -3</c>) — the SQL
    /// convention (Calcite/PostgreSQL-numeric/SQL Server/Oracle/DuckDB/Spark).
    /// The Clast.DatabaseDecimal <c>Rescale128</c> rounds half to even, so the
    /// rounding step is done here directly on the Int128 mantissa. Result type is
    /// the same as input — dropped digits are filled back with trailing zeros so
    /// <c>ROUND(1.236, 2)</c> at scale 3 returns mantissa 1240 (= 1.240).
    /// Negative <paramref name="digits"/> rounds before the decimal point
    /// (e.g. <c>ROUND(123.4, -1)</c> → <c>120.0</c> at scale 1). Dropping more than 38
    /// digits leaves 0: every mantissa is below 10^38, less than half of 10^39.
    /// </summary>
    public static Decimal128 Round(Decimal128 v, byte scale, int digits)
    {
        if (digits >= scale)
        {
            return v;
        }

        if ((long)scale - digits > 38)
        {
            return new Decimal128(Int128.Zero);
        }

        // Drop precision from `scale` to `digits`, rounding half away from zero.
        // pow = 10^(scale - digits); q = trunc(m / pow); if the dropped remainder
        // is >= half a unit, step the quotient one further from zero.
        var pow = ScaleHelper.Rescale128(Int128.One, 0, scale - digits);   // exact 10^drop
        var m = v.Mantissa;
        var q = m / pow;                       // truncates toward zero
        var r = m - (q * pow);                 // remainder, carries the sign of m
        var rAbs = r < Int128.Zero ? -r : r;
        // rAbs >= pow - rAbs, not rAbs * 2 >= pow: 38 nines doubled leaves Int128 (#48 review).
        if (rAbs >= pow - rAbs)
        {
            q += m < Int128.Zero ? -Int128.One : Int128.One;
        }

        // Pad zeros back to the column's scale so the result type matches.
        return new Decimal128(q * pow);
    }
}
