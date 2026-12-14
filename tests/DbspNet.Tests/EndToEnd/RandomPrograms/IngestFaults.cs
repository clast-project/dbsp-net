// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Clast.DatabaseDecimal.Values;
using DbspNet.Arrow;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using Schema = DbspNet.Sql.Plan.Schema;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>
/// One ingest error planted in a push (docs/design-data-errors.md, the gate's ingest family): row
/// <see cref="Row"/> of the push, column <see cref="Column"/>, breaks the contract with
/// <see cref="Code"/>. An <c>object?[]</c> push carries the bad cell in the row itself; an Arrow push
/// carries the clean row, and <see cref="IngestFaults.Batch"/> corrupts that cell (or, for a batch
/// error, the whole column) as it builds the batch. The row is found by reference, so a shrunk push
/// that dropped it is not well-formed (<see cref="ProgramOracle"/>).
/// </summary>
internal sealed record IngestFault(object?[] Row, int Column, IngestErrorCode Code)
{
    public override string ToString() => $"{IngestErrors.Name(Code)} in column {Column}";
}

/// <summary>The ingest faults a table's columns admit, and the Arrow batches the gate pushes.</summary>
internal static class IngestFaults
{
    /// <summary>The SQL types of <paramref name="table"/>'s columns in <paramref name="f"/>'s DDL.</summary>
    public static Schema Schema(TypeFamily f, string table)
    {
        var ddl = f.Ddl.Single(d => d.StartsWith($"CREATE TABLE {table} ", StringComparison.Ordinal));
        var body = ddl[(ddl.IndexOf('(') + 1)..ddl.LastIndexOf(')')];
        if (body.Contains("WITH", StringComparison.Ordinal))
        {
            body = ddl[(ddl.IndexOf('(') + 1)..ddl.IndexOf(") WITH", StringComparison.Ordinal)];
        }

        // Split on the commas between columns (not those inside DECIMAL(p, s)).
        var columns = Regex.Split(body, @",(?![^(]*\))").Select(c => c.Trim()).ToList();
        return new Schema(columns.Select(c =>
        {
            var name = c[..c.IndexOf(' ')];
            var rest = c[(name.Length + 1)..];
            var notNull = rest.EndsWith("NOT NULL", StringComparison.Ordinal);
            return new SchemaColumn(name, Type(notNull ? rest[..^"NOT NULL".Length].Trim() : rest, !notNull));
        }).ToList());
    }

    private static SqlType Type(string sql, bool nullable)
    {
        if (sql.StartsWith("DECIMAL", StringComparison.Ordinal))
        {
            var ps = sql[(sql.IndexOf('(') + 1)..sql.IndexOf(')')].Split(',');
            return new SqlDecimalType(
                int.Parse(ps[0], CultureInfo.InvariantCulture), int.Parse(ps[1], CultureInfo.InvariantCulture), nullable);
        }

        return sql switch
        {
            "INT" => new SqlIntegerType(nullable),
            "BIGINT" => new SqlBigintType(nullable),
            "DOUBLE" => new SqlDoubleType(nullable),
            "BOOLEAN" => new SqlBooleanType(nullable),
            "VARCHAR" => new SqlVarcharType(null, nullable),
            "DATE" => new SqlDateType(nullable),
            "TIMESTAMP" => new SqlTimestampType(nullable),
            "TIME" => new SqlTimeType(nullable),
            _ => throw new NotSupportedException($"IngestFaults: no type {sql}"),
        };
    }

    /// <summary>The codes a cell of <paramref name="type"/> can carry: in an <c>object?[]</c> push
    /// (<paramref name="arrow"/> false) or an Arrow batch.</summary>
    public static IngestErrorCode[] Codes(SqlType type, bool arrow)
    {
        var codes = new List<IngestErrorCode> { arrow ? IngestErrorCode.ArrowType : IngestErrorCode.WrongType };
        switch (type)
        {
            case SqlVarcharType:
                codes.Add(IngestErrorCode.InvalidUtf8);
                break;
            case SqlDecimalType:
                codes.Add(IngestErrorCode.DecimalPrecision);
                codes.Add(arrow ? IngestErrorCode.DecimalScale : IngestErrorCode.MalformedDecimal);
                break;
            case SqlDateType:
                codes.Add(IngestErrorCode.DateOutOfRange);
                break;
            case SqlTimestampType:
                codes.Add(IngestErrorCode.TimestampOutOfRange);
                break;
            case SqlTimeType:
                codes.Add(IngestErrorCode.TimeOutOfRange);
                break;
        }

        return [.. codes];
    }

    /// <summary>A cell of <paramref name="type"/> that breaks the contract with <paramref name="code"/>
    /// in an <c>object?[]</c> push.</summary>
    public static object BadCell(Random r, SqlType type, IngestErrorCode code) => code switch
    {
        IngestErrorCode.WrongType => type switch
        {
            SqlIntegerType => 1L,
            SqlBigintType => 1,
            SqlDoubleType => 1f,
            SqlBooleanType => 1,
            SqlVarcharType => 'x',
            SqlDecimalType => 1.5m,
            SqlDateType => "2000-01-01",
            SqlTimestampType => DateTime.UnixEpoch,
            SqlTimeType => TimeSpan.Zero,
            _ => throw new NotSupportedException(type.Name),
        },
        IngestErrorCode.InvalidUtf8 => r.Next(2) == 0 ? Utf8String.FromBytes(new byte[] { 0x61, 0xC3 }) : "a\uDC00",
        IngestErrorCode.DecimalPrecision => r.Next(2) == 0
            ? new Decimal128(Pow10(((SqlDecimalType)type).Precision) * (r.Next(2) == 0 ? 1 : -1))
            : new string('9', ((SqlDecimalType)type).Precision - ((SqlDecimalType)type).Scale + 1),
        IngestErrorCode.MalformedDecimal => "1.2.3",
        IngestErrorCode.DateOutOfRange => new Date32(r.Next(2) == 0 ? TemporalRange.MaxDays + 1 : TemporalRange.MinDays - 1),
        IngestErrorCode.TimestampOutOfRange => new Timestamp(r.Next(2) == 0 ? TemporalRange.MaxMicros + 1 : TemporalRange.MinMicros - 1),
        IngestErrorCode.TimeOutOfRange => new Time64(r.Next(2) == 0 ? -1 : 86_400_000_000L),
        _ => throw new NotSupportedException(code.ToString()),
    };

    private static Int128 Pow10(int p)
    {
        Int128 v = 1;
        for (var i = 0; i < p; i++)
        {
            v *= 10;
        }

        return v;
    }

    /// <summary>
    /// <paramref name="push"/> as an Arrow batch over <paramref name="schema"/>, with its weights. A
    /// fault in an Arrow push corrupts its cell (a row error) or replaces its column with one of the
    /// wrong Arrow type or DECIMAL scale (a batch error).
    /// </summary>
    public static (RecordBatch Batch, long[] Weights) Batch(Push push, Schema schema)
    {
        var rows = push.Changes.Select(c => c.Row).ToArray();
        var weights = push.Changes.Select(c => c.Weight).ToArray();
        var badRow = push.Fault is { } f ? System.Array.FindIndex(rows, x => ReferenceEquals(x, f.Row)) : -1;
        var b = new RecordBatch.Builder();
        for (var c = 0; c < schema.Count; c++)
        {
            var type = schema[c].Type;
            var cells = rows.Select(row => row[c] is string s ? Encode(type, s) : row[c]).ToArray();
            var array = push.Fault is { } fault && fault.Column == c
                ? Corrupt(type, cells, badRow, fault.Code)
                : ArrowColumns.Build(type, cells);
            b.Append(schema[c].Name, true, array);
        }

        return (b.Build(), weights);
    }

    // A good push's string cells (the families' VARCHAR and DECIMAL values are storage-typed already).
    private static object? Encode(SqlType type, string s) => type switch
    {
        SqlVarcharType => Utf8String.Of(s),
        _ => s,
    };

    // A validity bitmap marking the null cells, with the bad row valid.
    private static ArrowBuffer Validity(object?[] cells, int row)
    {
        var b = new ArrowBuffer.BitmapBuilder();
        for (var i = 0; i < cells.Length; i++)
        {
            b.Append(i == row || cells[i] is not null);
        }

        return b.Build();
    }

    private static int NullCount(object?[] cells, int row) => cells.Where((x, i) => i != row && x is null).Count();

    private static IArrowArray Corrupt(SqlType type, object?[] cells, int row, IngestErrorCode code)
    {
        switch (code)
        {
            case IngestErrorCode.ArrowType:
                return type switch
                {
                    // The cases that crashed before PR 2: an integer of the wrong width, a DECIMAL of the
                    // wrong Arrow type, a FixedSizeBinary(16) TIMESTAMP.
                    SqlIntegerType => new Int64Array.Builder().AppendRange(cells.Select(x => x is int i ? i : 0L)).Build(),
                    SqlDecimalType => new Int32Array.Builder().AppendRange(cells.Select(_ => 0)).Build(),
                    SqlTimestampType => new FixedSizeBinaryArray(new ArrayData(
                        new FixedSizeBinaryType(16), cells.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(new byte[16 * cells.Length])])),
                    SqlBigintType => new Int32Array.Builder().AppendRange(cells.Select(_ => 0)).Build(),
                    _ => new Int64Array.Builder().AppendRange(cells.Select(_ => 0L)).Build(),
                };
            case IngestErrorCode.DecimalScale:
                {
                    var d = (SqlDecimalType)type;
                    var builder = new Decimal128Array.Builder(new Decimal128Type(38, d.Scale + 1));
                    foreach (var cell in cells)
                    {
                        if (cell is null)
                        {
                            builder.AppendNull();
                        }
                        else
                        {
                            builder.Append(0m);
                        }
                    }

                    return builder.Build();
                }

            case IngestErrorCode.InvalidUtf8:
                {
                    var builder = new StringArray.Builder();
                    for (var i = 0; i < cells.Length; i++)
                    {
                        if (i == row)
                        {
                            builder.Append([0x61, 0xC3]);
                        }
                        else if (cells[i] is Utf8String u)
                        {
                            builder.Append(u.Span);
                        }
                        else
                        {
                            builder.AppendNull();
                        }
                    }

                    return builder.Build();
                }

            case IngestErrorCode.DecimalPrecision:
                {
                    // Arrow's own precision is 38, so the mantissa reaches the declared-precision check.
                    var d = (SqlDecimalType)type;
                    var bad = (object?[])cells.Clone();
                    bad[row] = new Decimal128(Pow10(d.Precision));
                    return ArrowColumns.Build(new SqlDecimalType(38, d.Scale, true), bad);
                }

            // The builders go through DateTime, which holds no out-of-range value: raw buffers instead.
            case IngestErrorCode.DateOutOfRange:
                {
                    var values = cells.Select((x, i) => i == row ? TemporalRange.MaxDays + 1 : x is Date32 d ? d.Days : 0).ToArray();
                    return new Date32Array(new ArrowBuffer.Builder<int>().AppendRange(values).Build(), Validity(cells, row), cells.Length, NullCount(cells, row), 0);
                }

            case IngestErrorCode.TimestampOutOfRange:
                {
                    var values = cells.Select((x, i) => i == row ? TemporalRange.MinMicros - 1 : x is Timestamp t ? t.Microseconds : 0L).ToArray();
                    return new TimestampArray(
                        new TimestampType(TimeUnit.Microsecond, (string?)null),
                        new ArrowBuffer.Builder<long>().AppendRange(values).Build(), Validity(cells, row), cells.Length, NullCount(cells, row), 0);
                }

            case IngestErrorCode.TimeOutOfRange:
                {
                    var values = cells.Select((x, i) => i == row ? 86_400_000_000L : x is Time64 t ? t.Microseconds : 0L).ToArray();
                    return new Time64Array(
                        new Time64Type(TimeUnit.Microsecond),
                        new ArrowBuffer.Builder<long>().AppendRange(values).Build(), Validity(cells, row), cells.Length, NullCount(cells, row), 0);
                }

            default:
                throw new NotSupportedException(code.ToString());
        }
    }
}
