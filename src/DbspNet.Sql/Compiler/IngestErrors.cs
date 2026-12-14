// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Sql.Compiler;

/// <summary>
/// The two kinds of ingest error (docs/design-data-errors.md, "Ingest: row errors, then a policy").
/// </summary>
public enum IngestErrorKind
{
    /// <summary>The batch's shape is wrong (a column's Arrow type, a DECIMAL scale): schema drift,
    /// which always fails the whole batch.</summary>
    Batch,

    /// <summary>One row's value is wrong (invalid UTF-8, a NULL in a NOT NULL column, a date out of
    /// range, ...). Today it fails the batch too; the quarantine policy routes the row to
    /// <c>error_view</c> instead.</summary>
    Row,
}

/// <summary>
/// What an ingest check found. Every check of the input contract (docs/input-contract.md) has one
/// code, and every code one <see cref="IngestErrorKind"/> (<see cref="IngestErrors.KindOf"/>).
/// </summary>
public enum IngestErrorCode
{
    // ---- batch errors ----

    /// <summary>A column's Arrow type does not hold the declared SQL type (an Int64 column for an
    /// INTEGER, an Int32 for a DECIMAL, FixedSizeBinary(16) for a TIMESTAMP).</summary>
    ArrowType,

    /// <summary>An Arrow DECIMAL column's scale is not the declared one.</summary>
    DecimalScale,

    /// <summary>A source batch lacks a declared column.</summary>
    MissingColumn,

    /// <summary>An Arrow batch whose column count is not the table's.</summary>
    ColumnCount,

    /// <summary>A weight column (an IPC <c>__weight</c>, a CDF <c>_change_type</c>) of the wrong type.</summary>
    WeightColumnType,

    // ---- row errors ----

    /// <summary>A VARCHAR value that is not valid UTF-8 (or a .NET string with a lone surrogate).</summary>
    InvalidUtf8,

    /// <summary>A NULL in a NOT NULL column.</summary>
    NullInNotNull,

    /// <summary>A delete (negative weight) on a table declared <c>append_only</c>.</summary>
    AppendOnlyDelete,

    /// <summary>A row whose weight is unreadable (a NULL <c>__weight</c>, a NULL or unknown change type).</summary>
    MalformedWeight,

    /// <summary>A DECIMAL value with more digits than the declared precision.</summary>
    DecimalPrecision,

    /// <summary>Text pushed to a DECIMAL column that is not a number.</summary>
    MalformedDecimal,

    /// <summary>A DATE outside 0001-01-01..9999-12-31.</summary>
    DateOutOfRange,

    /// <summary>A TIMESTAMP outside 0001-01-01 00:00:00..9999-12-31 23:59:59.999999.</summary>
    TimestampOutOfRange,

    /// <summary>A TIME outside 00:00:00..23:59:59.999999.</summary>
    TimeOutOfRange,

    /// <summary>An <c>object?[]</c> cell whose CLR type the column does not take (a <c>long</c> in an
    /// INTEGER, a <c>string</c> in a DATE).</summary>
    WrongType,
}

/// <summary>
/// The one place ingest errors are raised. Every check calls <see cref="Batch"/> or <see cref="Row"/>,
/// so the quarantine policy (docs/design-data-errors.md, PR 3) changes what <see cref="Row"/> does
/// (log the row, skip it) without touching the checks.
/// </summary>
internal static class IngestErrors
{
    /// <summary>The kind of <paramref name="code"/>.</summary>
    public static IngestErrorKind KindOf(IngestErrorCode code) =>
        code <= IngestErrorCode.WeightColumnType ? IngestErrorKind.Batch : IngestErrorKind.Row;

    /// <summary>The stable snake_case name of <paramref name="code"/> (<c>invalid_utf8</c>), for logs
    /// and <c>error_view</c>.</summary>
    public static string Name(IngestErrorCode code) => code switch
    {
        IngestErrorCode.ArrowType => "arrow_type",
        IngestErrorCode.DecimalScale => "decimal_scale",
        IngestErrorCode.MissingColumn => "missing_column",
        IngestErrorCode.ColumnCount => "column_count",
        IngestErrorCode.WeightColumnType => "weight_column_type",
        IngestErrorCode.InvalidUtf8 => "invalid_utf8",
        IngestErrorCode.NullInNotNull => "null_in_not_null",
        IngestErrorCode.AppendOnlyDelete => "append_only_delete",
        IngestErrorCode.MalformedWeight => "malformed_weight",
        IngestErrorCode.DecimalPrecision => "decimal_precision",
        IngestErrorCode.MalformedDecimal => "malformed_decimal",
        IngestErrorCode.DateOutOfRange => "date_out_of_range",
        IngestErrorCode.TimestampOutOfRange => "timestamp_out_of_range",
        IngestErrorCode.TimeOutOfRange => "time_out_of_range",
        IngestErrorCode.WrongType => "wrong_type",
        _ => throw new ArgumentOutOfRangeException(nameof(code)),
    };

    /// <summary>A batch error: the whole batch is rejected.</summary>
    public static InputContractException Batch(
        IngestErrorCode code, string message, string? table, string? column = null, Exception? inner = null)
    {
        System.Diagnostics.Debug.Assert(KindOf(code) == IngestErrorKind.Batch, $"{code} is a row error");
        return new InputContractException(message, table, column, row: null, inner, code);
    }

    /// <summary>A row error in row <paramref name="row"/> (its position in the push or batch).
    /// Today the batch is rejected with it.</summary>
    public static InputContractException Row(
        IngestErrorCode code, string message, string? table, string? column, long row, Exception? inner = null)
    {
        System.Diagnostics.Debug.Assert(KindOf(code) == IngestErrorKind.Row, $"{code} is a batch error");
        return new InputContractException(message, table, column, row, inner, code);
    }
}
