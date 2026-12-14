// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using Clast.DatabaseDecimal.Values;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// Input that breaks the engine's input contract (docs/input-contract.md): a NULL in a NOT NULL
/// column, a delete on an <c>append_only</c> table, VARCHAR bytes that are not UTF-8, Arrow data
/// that doesn't match the declared type, a value out of its type's range, malformed change weights,
/// or a scalar subquery that returns more than one row. Ingest checks throw before anything reaches
/// the circuit, so the rejected push changes no state; the scalar-subquery check throws from the step.
/// </summary>
public sealed class InputContractException : Exception
{
    public InputContractException(
        string message, string? table = null, string? column = null, long? row = null, Exception? inner = null)
        : this(message, table, column, row, inner, code: null)
    {
    }

    internal InputContractException(
        string message, string? table, string? column, long? row, Exception? inner, IngestErrorCode? code)
        : base(Describe(message, table, column, row), inner)
    {
        Detail = message;
        Table = table;
        Column = column;
        Row = row;
        Code = code;
    }

    /// <summary>The table the input was pushed to, when known.</summary>
    public string? Table { get; }

    /// <summary>The message without the table, column and row.</summary>
    internal string Detail { get; }

    /// <summary>The offending column, when the violation is in one.</summary>
    public string? Column { get; }

    /// <summary>The 0-based position of the offending row in its push or batch, when known.</summary>
    public long? Row { get; }

    /// <summary>Which ingest check failed; null for a violation found in the step (a scalar subquery
    /// of two rows).</summary>
    public IngestErrorCode? Code { get; }

    /// <summary>Whether an ingest check failed on the batch's shape or on one row's value
    /// (docs/design-data-errors.md); null when <see cref="Code"/> is.</summary>
    public IngestErrorKind? Kind => Code is { } c ? IngestErrors.KindOf(c) : null;

    /// <summary>The same error at row <paramref name="row"/>: a caller that pushes several batches
    /// as one names the row's position in the whole push.</summary>
    internal InputContractException AtRow(long row) => new(Detail, Table, Column, row, InnerException, Code);

    private static string Describe(string message, string? table, string? column, long? row)
    {
        var where = new List<string>(3);
        if (table is not null)
        {
            where.Add($"table '{table}'");
        }

        if (column is not null)
        {
            where.Add($"column '{column}'");
        }

        if (row is not null)
        {
            where.Add($"row {row}");
        }

        return where.Count == 0 ? message : $"{message} ({string.Join(", ", where)})";
    }
}

/// <summary>
/// The per-row ingest checks for one source table (docs/input-contract.md), every one a row error
/// (<see cref="IngestErrors.Row"/>):
/// <list type="bullet">
/// <item>no NULL in a NOT NULL column, and no negative weight on a table declared <c>append_only</c>
/// (rows B and C): <see cref="CheckDecoded"/>, which an Arrow push runs on rows its decoder has
/// already type- and value-checked;</item>
/// <item>for an <c>object?[]</c> push, also each cell's CLR type (the column's storage type, or a
/// <see cref="string"/> for VARCHAR and DECIMAL) and the value checks an Arrow push makes: VARCHAR is
/// valid UTF-8, DECIMAL fits its precision, DATE and TIMESTAMP lie in 0001–9999 and TIME in a day
/// (<see cref="Check"/>).</item>
/// </list>
/// Each costs a test or two per cell and allocates nothing (0 B/ev on the Nexmark gate).
/// </summary>
internal sealed class InputContract
{
    private readonly int[] _notNull;
    private readonly bool[] _isNotNull;

    // Per column: the CLR type a non-null cell must have, whether a string is also taken (VARCHAR,
    // DECIMAL: BoundaryEncoder converts it), and the value check its type needs.
    private readonly Type[] _clr;
    private readonly bool[] _text;
    private readonly ValueCheck[] _check;

    internal InputContract(string table, Schema schema, bool appendOnly)
    {
        Table = table;
        Schema = schema;
        AppendOnly = appendOnly;
        var notNull = new List<int>();
        _clr = new Type[schema.Count];
        _text = new bool[schema.Count];
        _check = new ValueCheck[schema.Count];
        _isNotNull = new bool[schema.Count];
        for (var i = 0; i < schema.Count; i++)
        {
            var type = schema[i].Type;
            if (!type.Nullable)
            {
                notNull.Add(i);
                _isNotNull[i] = true;
            }

            _clr[i] = type.ClrType;
            _text[i] = type is SqlVarcharType or SqlDecimalType;
            _check[i] = type switch
            {
                SqlVarcharType => ValueCheck.Utf8,
                SqlDecimalType => ValueCheck.Decimal,
                SqlDateType => ValueCheck.Date,
                SqlTimestampType => ValueCheck.Timestamp,
                SqlTimeType => ValueCheck.Time,
                _ => ValueCheck.None,
            };
        }

        _notNull = notNull.ToArray();
    }

    private enum ValueCheck : byte
    {
        None,
        Utf8,
        Decimal,
        Date,
        Timestamp,
        Time,
    }

    internal string Table { get; }

    internal Schema Schema { get; }

    internal bool AppendOnly { get; }

    /// <summary>Whether <paramref name="values"/> (row <paramref name="row"/> of its push) with
    /// <paramref name="weight"/> meets the contract: no negative weight on an <c>append_only</c> table,
    /// then each column left to right, its NULL or its cell's CLR type and value. The first violation
    /// is reported (<see cref="RowFaults.Report"/>): thrown under reject (<paramref name="faults"/>
    /// null), else recorded, and the row is bad.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool Check(object?[] values, long weight, long row, RowFaults? faults = null)
    {
        if (weight < 0 && AppendOnly)
        {
            RowFaults.Report(faults, RowFaults.WeightOrder, DeleteError(row));
            return false;
        }

        var n = Math.Min(values.Length, _clr.Length);
        for (var i = 0; i < n; i++)
        {
            if (values[i] is { } v)
            {
                if (!CheckCell(v, i, row, faults))
                {
                    return false;
                }
            }
            else if (_isNotNull[i])
            {
                RowFaults.Report(faults, i, NullError(i, row));
                return false;
            }
        }

        return true;
    }

    /// <summary>One non-null cell's CLR type, then its value.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool CheckCell(object v, int column, long row, RowFaults? faults)
    {
        if (v.GetType() != _clr[column])
        {
            if (v is string s && _text[column])
            {
                return CheckText(s, column, row, faults);
            }

            RowFaults.Report(faults, column, WrongTypeError(v, column, row));
            return false;
        }

        return _check[column] == ValueCheck.None || CheckValue(v, column, row, faults);
    }

    /// <summary>The checks a decoded row still needs: no negative weight on an <c>append_only</c>
    /// table, no NULL in a NOT NULL column. Reports as <see cref="Check"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool CheckDecoded(object?[] values, long weight, long row, RowFaults? faults = null)
    {
        if (weight < 0 && AppendOnly)
        {
            RowFaults.Report(faults, RowFaults.WeightOrder, DeleteError(row));
            return false;
        }

        var notNull = _notNull;
        for (var i = 0; i < notNull.Length; i++)
        {
            if (values[notNull[i]] is null)
            {
                RowFaults.Report(faults, notNull[i], NullError(notNull[i], row));
                return false;
            }
        }

        return true;
    }

    /// <summary>The checks for a columnar push (<paramref name="columns"/>[c][r]): weights and NULLs,
    /// and with <paramref name="cells"/> each cell's type and value, as <see cref="Check"/>. Under
    /// quarantine every bad row is recorded (its first error in <see cref="Check"/>'s order).</summary>
    internal void CheckColumns(
        object?[][] columns, long[]? weights, int rowCount, long firstRow, bool cells = true, RowFaults? faults = null)
    {
        if (AppendOnly && weights is not null)
        {
            for (var r = 0; r < rowCount; r++)
            {
                if (weights[r] < 0)
                {
                    RowFaults.Report(faults, RowFaults.WeightOrder, DeleteError(firstRow + r));
                }
            }
        }

        foreach (var c in _notNull)
        {
            var column = columns[c];
            for (var r = 0; r < rowCount; r++)
            {
                if (column[r] is null)
                {
                    RowFaults.Report(faults, c, NullError(c, firstRow + r));
                }
            }
        }

        if (!cells)
        {
            return;
        }

        for (var c = 0; c < _clr.Length; c++)
        {
            var column = columns[c];
            for (var r = 0; r < rowCount; r++)
            {
                if (column[r] is { } v)
                {
                    CheckCell(v, c, firstRow + r, faults);
                }
            }
        }
    }

    // A cell of the column's own CLR type whose type needs a value check.
    private bool CheckValue(object v, int column, long row, RowFaults? faults)
    {
        InputContractException? error = null;
        switch (_check[column])
        {
            case ValueCheck.Utf8 when IngestValidation.Utf8:
                if (IngestValidation.FirstInvalidUtf8(((Utf8String)v).Span) is var bad and >= 0)
                {
                    error = IngestErrors.Row(
                        IngestErrorCode.InvalidUtf8, $"VARCHAR value is not valid UTF-8 at byte {bad}", Table, Schema[column].Name, row);
                }

                break;
            case ValueCheck.Decimal:
                var d = (SqlDecimalType)Schema[column].Type;
                if (!IngestValidation.FitsPrecision(((Decimal128)v).Mantissa, d.Precision))
                {
                    error = IngestErrors.Row(
                        IngestErrorCode.DecimalPrecision,
                        $"DECIMAL value with mantissa {((Decimal128)v).Mantissa} does not fit DECIMAL({d.Precision}, {d.Scale})",
                        Table, Schema[column].Name, row);
                }

                break;
            case ValueCheck.Date:
                if (!TemporalRange.InRange((Date32)v))
                {
                    error = IngestErrors.Row(
                        IngestErrorCode.DateOutOfRange, IngestValidation.DateMessage(((Date32)v).Days),
                        Table, Schema[column].Name, row);
                }

                break;
            case ValueCheck.Timestamp:
                if (!TemporalRange.InRange((Timestamp)v))
                {
                    error = IngestErrors.Row(
                        IngestErrorCode.TimestampOutOfRange, IngestValidation.TimestampMessage(((Timestamp)v).Microseconds, "µs"),
                        Table, Schema[column].Name, row);
                }

                break;
            case ValueCheck.Time:
                if (!IngestValidation.InDay(((Time64)v).Microseconds))
                {
                    error = IngestErrors.Row(
                        IngestErrorCode.TimeOutOfRange, IngestValidation.TimeMessage(((Time64)v).Microseconds, "µs"),
                        Table, Schema[column].Name, row);
                }

                break;
        }

        if (error is null)
        {
            return true;
        }

        RowFaults.Report(faults, column, error);
        return false;
    }

    // A string in a VARCHAR or DECIMAL column: BoundaryEncoder encodes it after the check, so the
    // check must find whatever that encode would trip on (a lone surrogate, which UTF-8 encoding
    // would silently replace; DECIMAL text that does not parse or does not fit).
    private bool CheckText(string s, int column, long row, RowFaults? faults)
    {
        switch (Schema[column].Type)
        {
            case SqlVarcharType:
                if (IngestValidation.Utf8 && !IngestValidation.IsValidUtf16(s))
                {
                    RowFaults.Report(faults, column, IngestErrors.Row(
                        IngestErrorCode.InvalidUtf8, "VARCHAR string holds a lone surrogate, which is not valid Unicode",
                        Table, Schema[column].Name, row));
                    return false;
                }

                break;
            case SqlDecimalType d:
                try
                {
                    Clast.DatabaseDecimal.Text.DecimalText.ParseDecimal128(
                        s, Clast.DatabaseDecimal.DecimalType.Numeric(d.Precision, d.Scale));
                }
                catch (Exception e) when (e is FormatException or OverflowException)
                {
                    var tooLarge = DbspNet.Sql.Expressions.SqlCasts.IsPlainDecimalText(
                        System.Text.Encoding.UTF8.GetBytes(s));
                    RowFaults.Report(faults, column, IngestErrors.Row(
                        tooLarge ? IngestErrorCode.DecimalPrecision : IngestErrorCode.MalformedDecimal,
                        tooLarge ? $"DECIMAL text '{s}' does not fit DECIMAL({d.Precision}, {d.Scale})" : $"DECIMAL text '{s}' is not a number",
                        Table, Schema[column].Name, row, e));
                    return false;
                }

                break;
        }

        return true;
    }

    private InputContractException WrongTypeError(object v, int column, long row)
    {
        var type = Schema[column].Type;
        var takes = _text[column] ? $"{_clr[column].Name} or String" : _clr[column].Name;
        return IngestErrors.Row(
            IngestErrorCode.WrongType,
            $"a {v.GetType().Name} was pushed to a {type.Name} column, which takes {takes}",
            Table, Schema[column].Name, row);
    }

    private InputContractException DeleteError(long row) =>
        IngestErrors.Row(
            IngestErrorCode.AppendOnlyDelete,
            "a delete (negative weight) was pushed to a table declared append_only", Table, column: null, row);

    private InputContractException NullError(int column, long row) =>
        IngestErrors.Row(
            IngestErrorCode.NullInNotNull, "NULL pushed to a NOT NULL column", Table, Schema[column].Name, row);
}

/// <summary>
/// The value checks shared by the <c>object?[]</c> push (<see cref="InputContract"/>) and the Arrow
/// decoder: the range of each type, and the messages, which follow Feldera's ("date value '…' out of
/// range").
/// </summary>
internal static class IngestValidation
{
    // DBSPNET_INGEST_VALIDATE (on by default) checks that every VARCHAR cell pushed is valid UTF-8
    // (docs/input-contract.md row D; docs/design-connectors.md, "The contract"). off passes malformed
    // bytes through: garbage in, garbage out. Tests override it per thread.
    [ThreadStatic]
    private static bool? _utf8Override;

    internal static bool Utf8
    {
        get => _utf8Override ?? DbspNet.Core.Configuration.DbspNetSettings.Current.IngestValidate;
        set => _utf8Override = value;
    }

    internal static void ResetUtf8() => _utf8Override = null;

    /// <summary>10^p for p = 0..38: a DECIMAL(p, s) mantissa lies strictly between ±10^p.</summary>
    private static readonly Int128[] Pow10 = BuildPow10();

    internal static bool FitsPrecision(Int128 mantissa, int precision)
    {
        var bound = Pow10[precision];
        return mantissa < bound && mantissa > -bound;
    }

    /// <summary>A TIME of <paramref name="micros"/> µs lies within one day.</summary>
    internal static bool InDay(long micros) => micros is >= 0 and < Interval.MicrosPerDay;

    /// <summary>The byte offset of the first invalid UTF-8 sequence in <paramref name="bytes"/>, or -1
    /// when they are valid.</summary>
    internal static int FirstInvalidUtf8(ReadOnlySpan<byte> bytes)
    {
        if (System.Text.Unicode.Utf8.IsValid(bytes))
        {
            return -1;
        }

        var offset = 0;
        while (offset < bytes.Length)
        {
            if (System.Text.Rune.DecodeFromUtf8(bytes[offset..], out _, out var consumed) != System.Buffers.OperationStatus.Done)
            {
                return offset;
            }

            offset += consumed;
        }

        return -1;
    }

    /// <summary>False when <paramref name="s"/> holds a surrogate that is not half of a pair.</summary>
    internal static bool IsValidUtf16(string s)
    {
        var span = s.AsSpan();
        var i = span.IndexOfAnyInRange('\uD800', '\uDFFF');
        while (i >= 0)
        {
            if (!char.IsHighSurrogate(span[i]) || i + 1 >= span.Length || !char.IsLowSurrogate(span[i + 1]))
            {
                return false;
            }

            span = span[(i + 2)..];
            i = span.IndexOfAnyInRange('\uD800', '\uDFFF');
        }

        return true;
    }

    internal static string DateMessage(long days) =>
        $"date value '{days}' (days since 1970-01-01) out of range: DATE is 0001-01-01 to 9999-12-31";

    internal static string TimestampMessage(long value, string unit) =>
        $"timestamp value '{value}' ({unit} since 1970-01-01) out of range: TIMESTAMP is 0001-01-01 to 9999-12-31";

    internal static string TimeMessage(long value, string unit) =>
        $"time value '{value}' ({unit} since midnight) out of range: TIME is 00:00:00 to 23:59:59.999999";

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
}

/// <summary>
/// <c>DBSPNET_SIGNED_INPUTS</c> (docs/input-contract.md row A): compile the operators that are
/// exact on arbitrary signed Z-sets instead of the ones that assume no negative integrated row
/// weight. The trace-backed typed aggregates replace the linear ones, outer joins keep their
/// padded side's columns, and a global rank at W&gt;1 stays on one worker. Tests override it per
/// thread; production reads the setting.
/// </summary>
internal static class SignedInputsMode
{
    [ThreadStatic]
    private static bool? _override;

    internal static bool Enabled
    {
        get => _override ?? DbspNet.Core.Configuration.DbspNetSettings.Current.SignedInputs;
        set => _override = value;
    }

    internal static void Reset() => _override = null;
}
