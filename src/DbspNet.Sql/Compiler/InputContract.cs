// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using DbspNet.Sql.Plan;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// Input that breaks the engine's input contract (docs/input-contract.md): a NULL in a NOT NULL
/// column, a delete on an <c>append_only</c> table, VARCHAR bytes that are not UTF-8, Arrow data
/// that doesn't match the declared type, malformed change weights, or a scalar subquery that
/// returns more than one row. Ingest checks throw before anything reaches the circuit, so the
/// rejected push changes no state; the scalar-subquery check throws from the step.
/// </summary>
public sealed class InputContractException : Exception
{
    public InputContractException(
        string message, string? table = null, string? column = null, long? row = null, Exception? inner = null)
        : base(Describe(message, table, column, row), inner)
    {
        Table = table;
        Column = column;
        Row = row;
    }

    /// <summary>The table the input was pushed to, when known.</summary>
    public string? Table { get; }

    /// <summary>The offending column, when the violation is in one.</summary>
    public string? Column { get; }

    /// <summary>The 0-based position of the offending row in its push or batch, when known.</summary>
    public long? Row { get; }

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
/// The per-row ingest checks for one source table: no NULL in a NOT NULL column, and no
/// negative weight on a table declared <c>append_only</c>. Both cost one test per cell or row
/// and allocate nothing (0 B/ev on the Nexmark gate; docs/input-contract.md rows B and C).
/// </summary>
internal sealed class InputContract
{
    private readonly int[] _notNull;

    internal InputContract(string table, Schema schema, bool appendOnly)
    {
        Table = table;
        Schema = schema;
        AppendOnly = appendOnly;
        var notNull = new List<int>();
        for (var i = 0; i < schema.Count; i++)
        {
            if (!schema[i].Type.Nullable)
            {
                notNull.Add(i);
            }
        }

        _notNull = notNull.ToArray();
    }

    internal string Table { get; }

    internal Schema Schema { get; }

    internal bool AppendOnly { get; }

    /// <summary>Throws <see cref="InputContractException"/> unless <paramref name="values"/> (row
    /// <paramref name="row"/> of its push) with <paramref name="weight"/> meets the contract.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void Check(object?[] values, long weight, long row)
    {
        if (weight < 0 && AppendOnly)
        {
            ThrowDelete(row);
        }

        var notNull = _notNull;
        for (var i = 0; i < notNull.Length; i++)
        {
            if (values[notNull[i]] is null)
            {
                ThrowNull(notNull[i], row);
            }
        }
    }

    /// <summary>The column check alone, for a columnar push (<paramref name="columns"/>[c][r]).</summary>
    internal void CheckColumns(object?[][] columns, long[]? weights, int rowCount, long firstRow)
    {
        if (AppendOnly && weights is not null)
        {
            for (var r = 0; r < rowCount; r++)
            {
                if (weights[r] < 0)
                {
                    ThrowDelete(firstRow + r);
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
                    ThrowNull(c, firstRow + r);
                }
            }
        }
    }

    private void ThrowDelete(long row) =>
        throw new InputContractException(
            "a delete (negative weight) was pushed to a table declared append_only", Table, row: row);

    private void ThrowNull(int column, long row) =>
        throw new InputContractException(
            "NULL pushed to a NOT NULL column", Table, Schema[column].Name, row);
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
