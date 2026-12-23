// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Plan;

/// <summary>
/// SQL → CLR type resolution and numeric/string coercion rules used by
/// <see cref="Resolver"/>. These rules follow PostgreSQL where it matters
/// for v1: numeric-promotion up a fixed lattice; strings are comparable only
/// with strings; booleans only with booleans.
/// </summary>
internal static class TypeInference
{
    /// <summary>Convert a parser-level <see cref="SqlTypeSpec"/> to a concrete
    /// <see cref="SqlType"/> with the given nullability.</summary>
    public static SqlType FromSpec(SqlTypeSpec spec, bool nullable) => spec.Name switch
    {
        "INTEGER" => new SqlIntegerType(nullable),
        // No native 8/16-bit type: stored as INTEGER; a CAST to them range-checks
        // (ResolvedCast.NarrowIntegerBits).
        "SMALLINT" or "TINYINT" => new SqlIntegerType(nullable),
        "BIGINT" => new SqlBigintType(nullable),
        "REAL" => new SqlRealType(nullable),
        "DOUBLE PRECISION" => new SqlDoubleType(nullable),
        "DECIMAL" => new SqlDecimalType(spec.Parameter1 ?? 38, spec.Parameter2 ?? 0, nullable),
        "VARCHAR" => new SqlVarcharType(spec.Parameter1, nullable),
        "CHAR" => new SqlVarcharType(spec.Parameter1, nullable),
        "BOOLEAN" => new SqlBooleanType(nullable),
        "DATE" => new SqlDateType(nullable),
        "TIME" => new SqlTimeType(nullable),
        "TIMESTAMP" => new SqlTimestampType(nullable),
        "INTERVAL" => new SqlIntervalType(
            spec.IntervalQualifier ?? throw new ResolveException("INTERVAL requires a field qualifier"),
            nullable),
        _ => throw new ResolveException($"unsupported type '{spec.Name}'"),
    };

    /// <summary>The width a CAST to <paramref name="spec"/> range-checks to: 16 for SMALLINT,
    /// 8 for TINYINT, 0 for any other type.</summary>
    public static int NarrowIntegerBits(SqlTypeSpec spec) => spec.Name switch
    {
        "SMALLINT" => 16,
        "TINYINT" => 8,
        _ => 0,
    };

    public static bool IsNumeric(SqlType t) =>
        t is SqlIntegerType or SqlBigintType or SqlRealType or SqlDoubleType or SqlDecimalType;

    public static bool IsString(SqlType t) => t is SqlVarcharType;

    public static bool IsBoolean(SqlType t) => t is SqlBooleanType;

    /// <summary>
    /// True for date/time/timestamp types. Temporal types are comparable and
    /// equatable only with their own kind — DATE with DATE, TIME with TIME,
    /// TIMESTAMP with TIMESTAMP. No implicit promotion across temporal kinds.
    /// </summary>
    public static bool IsTemporal(SqlType t) =>
        t is SqlDateType or SqlTimeType or SqlTimestampType;

    /// <summary>
    /// Promote two numerics to their common supertype for arithmetic /
    /// comparison. Result nullability is <c>a.Nullable || b.Nullable</c>.
    /// </summary>
    public static SqlType CommonNumericType(SqlType a, SqlType b)
    {
        // An untyped NULL adopts the peer type (nullable).
        if (a is SqlNullType)
        {
            return b.WithNullable(true);
        }

        if (b is SqlNullType)
        {
            return a.WithNullable(true);
        }

        if (!IsNumeric(a) || !IsNumeric(b))
        {
            throw new ResolveException($"numeric operand expected; got {a.Display} and {b.Display}");
        }

        var nullable = a.Nullable || b.Nullable;
        var rank = Math.Max(NumericRank(a), NumericRank(b));
        return rank switch
        {
            1 => new SqlIntegerType(nullable),
            2 => new SqlBigintType(nullable),
            3 => CombineDecimal(a, b, nullable),
            4 => new SqlRealType(nullable),
            5 => new SqlDoubleType(nullable),
            _ => throw new InvalidOperationException(),
        };
    }

    public static SqlType CommonComparableType(SqlType a, SqlType b) =>
        CommonComparableType(a, b, NumericStringCoercionMode.Enabled);

    /// <summary>
    /// <see cref="CommonComparableType(SqlType, SqlType)"/> with numeric-string coercion given, not
    /// read from <see cref="NumericStringCoercionMode"/>: for a caller that runs after
    /// <c>SqlProgram.Resolve</c> has restored the thread's switch.
    /// </summary>
    public static SqlType CommonComparableType(SqlType a, SqlType b, bool numericStringCoercion)
    {
        // An untyped NULL is comparable to anything and adopts the peer type
        // (nullable). Two untyped NULLs stay untyped.
        if (a is SqlNullType)
        {
            return b.WithNullable(true);
        }

        if (b is SqlNullType)
        {
            return a.WithNullable(true);
        }

        if (IsNumeric(a) && IsNumeric(b))
        {
            return CommonNumericType(a, b);
        }

        if (IsString(a) && IsString(b))
        {
            var nullable = a.Nullable || b.Nullable;
            // Preserve max length if both sides have one, otherwise leave open.
            int? len = null;
            if (a is SqlVarcharType va && b is SqlVarcharType vb && va.MaxLength is { } la && vb.MaxLength is { } lb)
            {
                len = Math.Max(la, lb);
            }

            return new SqlVarcharType(len, nullable);
        }

        if (IsBoolean(a) && IsBoolean(b))
        {
            return new SqlBooleanType(a.Nullable || b.Nullable);
        }

        if (a is SqlDateType && b is SqlDateType)
        {
            return new SqlDateType(a.Nullable || b.Nullable);
        }

        if (a is SqlTimeType && b is SqlTimeType)
        {
            return new SqlTimeType(a.Nullable || b.Nullable);
        }

        if (a is SqlTimestampType && b is SqlTimestampType)
        {
            return new SqlTimestampType(a.Nullable || b.Nullable);
        }

        // DATE and TIMESTAMP are comparable — the DATE side coerces to TIMESTAMP
        // (midnight of that day), matching PostgreSQL / Spark. The same-type arms
        // above already handled DATE=DATE and TIMESTAMP=TIMESTAMP, so this fires
        // only for the mixed pair. Used by the TPC-DI temporal-validity joins
        // (`dm_date BETWEEN effective_timestamp AND end_timestamp`).
        if (a is SqlDateType or SqlTimestampType && b is SqlDateType or SqlTimestampType)
        {
            return new SqlTimestampType(a.Nullable || b.Nullable);
        }

        // Two intervals are comparable; the result keeps the left qualifier
        // when both share an interval class, else falls back to a generic
        // day-time qualifier (comparison itself is by (months, micros)).
        if (a is SqlIntervalType ia && b is SqlIntervalType ib)
        {
            var nullable = a.Nullable || b.Nullable;
            return ia.IsYearMonth == ib.IsYearMonth
                ? new SqlIntervalType(ia.Qualifier, nullable)
                : new SqlIntervalType(IntervalQualifier.DayToSecond, nullable);
        }

        // Numeric ↔ string. PostgreSQL rejects this for a column pair (default);
        // SQL Server / Oracle / MySQL / DuckDB / Spark / Calcite (Feldera) coerce
        // the string to the numeric type. Opt in via NumericStringCoercionMode
        // (used by ivm-bench's dim_account USING(broker_id)). MaybeCast then casts
        // the string operand — a non-numeric string fails on the runtime parse.
        if (numericStringCoercion)
        {
            if (IsNumeric(a) && IsString(b))
            {
                return a.WithNullable(a.Nullable || b.Nullable);
            }

            if (IsString(a) && IsNumeric(b))
            {
                return b.WithNullable(a.Nullable || b.Nullable);
            }
        }

        throw new ResolveException($"types {a.Display} and {b.Display} are not comparable");
    }

    private static int NumericRank(SqlType t) => t switch
    {
        SqlIntegerType => 1,
        SqlBigintType => 2,
        SqlDecimalType => 3,
        SqlRealType => 4,
        SqlDoubleType => 5,
        _ => 0,
    };

    /// <summary>
    /// The common type of a DECIMAL and a DECIMAL or an integer. Two DECIMALs get the larger
    /// scale and room for the larger integer part, so the type holds both:
    /// <c>DECIMAL(5,2)</c> and <c>DECIMAL(4,3)</c> make <c>DECIMAL(6,3)</c> (Calcite's least
    /// restrictive type, and SQL Server's and DuckDB's). Past 38 digits no DECIMAL holds both; the
    /// precision stops at 38 and the larger scale is kept, so a value whose integer part does not fit
    /// fails the step. An integer beside a DECIMAL(p, s) makes a DECIMAL(38, s).
    /// </summary>
    private static SqlDecimalType CombineDecimal(SqlType a, SqlType b, bool nullable)
    {
        if (a is SqlDecimalType da && b is SqlDecimalType db)
        {
            var scale = Math.Max(da.Scale, db.Scale);
            var integerDigits = Math.Max(da.Precision - da.Scale, db.Precision - db.Scale);
            return new SqlDecimalType(Math.Min(integerDigits + scale, 38), scale, nullable);
        }

        var dec = a as SqlDecimalType ?? (SqlDecimalType)b;
        return new SqlDecimalType(38, dec.Scale, nullable);
    }

    /// <summary>
    /// Operator-specific result type for decimal arithmetic, following the
    /// SQL Server / Substrait promotion rules implemented in
    /// <see cref="Clast.DatabaseDecimal.Arithmetic.DecimalTypeRules"/>:
    /// addition / subtraction grow precision by one (carry digit), multiplication
    /// grows scale by the sum of operand scales, division extends scale to
    /// preserve fractional precision, all clamped to 38 with scale-borrowing.
    ///
    /// <para>Both operands must be at numeric rank ≤ 3 (INT / BIGINT / DECIMAL).
    /// Non-decimal numeric operands are promoted to a DECIMAL of matching
    /// precision (INT → DECIMAL(10, 0), BIGINT → DECIMAL(19, 0)).</para>
    /// </summary>
    public static SqlDecimalType DecimalArithmeticType(
        BinaryOperator op, SqlType a, SqlType b)
    {
        var nullable = a.Nullable || b.Nullable;
        var ad = ToDecimalForArithmetic(a);
        var bd = ToDecimalForArithmetic(b);

        var result = op switch
        {
            BinaryOperator.Add => Clast.DatabaseDecimal.Arithmetic.DecimalTypeRules.Add(ad, bd),
            BinaryOperator.Subtract => Clast.DatabaseDecimal.Arithmetic.DecimalTypeRules.Subtract(ad, bd),
            BinaryOperator.Multiply => Clast.DatabaseDecimal.Arithmetic.DecimalTypeRules.Multiply(ad, bd),
            BinaryOperator.Divide => Clast.DatabaseDecimal.Arithmetic.DecimalTypeRules.Divide(ad, bd),
            BinaryOperator.Modulo => Clast.DatabaseDecimal.Arithmetic.DecimalTypeRules.Modulus(ad, bd),
            _ => throw new InvalidOperationException(
                $"DecimalArithmeticType called for non-arithmetic operator {op}"),
        };

        return new SqlDecimalType(result.Precision, result.Scale, nullable);
    }

    /// <summary>
    /// Map a numeric SQL type to its <see cref="Clast.DatabaseDecimal.DecimalType"/>
    /// for arithmetic. INT, BIGINT, and DECIMAL pass through; other numerics
    /// (REAL, DOUBLE) shouldn't reach this path — the resolver routes them
    /// through <see cref="CommonNumericType"/> which returns a float type
    /// instead of a decimal.
    /// </summary>
    private static Clast.DatabaseDecimal.DecimalType ToDecimalForArithmetic(SqlType t) => t switch
    {
        SqlDecimalType d => Clast.DatabaseDecimal.DecimalType.Numeric(d.Precision, d.Scale),
        SqlIntegerType => Clast.DatabaseDecimal.DecimalType.Numeric(10, 0),
        SqlBigintType => Clast.DatabaseDecimal.DecimalType.Numeric(19, 0),
        _ => throw new InvalidOperationException(
            $"non-decimal type {t.Display} reached decimal arithmetic path"),
    };

    /// <summary>
    /// Type returned by a comparison operator on the given operand types —
    /// always BOOLEAN, nullable iff either operand is nullable.
    /// </summary>
    public static SqlType ComparisonResult(SqlType a, SqlType b)
    {
        // Validate comparability eagerly (throws if not).
        _ = CommonComparableType(a, b);
        return new SqlBooleanType(a.Nullable || b.Nullable);
    }
}
