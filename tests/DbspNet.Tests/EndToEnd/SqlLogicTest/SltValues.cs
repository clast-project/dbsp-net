// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Numerics;
using System.Security.Cryptography;
using System.Text;
using Clast.DatabaseDecimal.Values;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.EndToEnd.RandomPrograms;

namespace DbspNet.Tests.EndToEnd.SqlLogicTest;

/// <summary>
/// sqllogictest's result rules (SQLite's <c>sqllogictest.c</c>, and net.hydromatic's <c>JdbcExecutor</c>,
/// which Feldera's runner uses):
/// <list type="bullet">
/// <item>A value renders by its column's letter in the query header, not by its SQL type: I as a 64-bit
/// integer (a fractional value truncates toward zero, a boolean is 1 or 0), R as <c>%.3f</c> of the value
/// as a double, T as text with every character outside 0x20–0x7E written <c>@</c> and the empty string
/// written <c>(empty)</c>. NULL is <c>NULL</c> in every column.</item>
/// <item>rowsort sorts the rows, comparing their rendered values left to right (ordinal string order);
/// valuesort sorts every value on its own; nosort keeps the query's order.</item>
/// <item>Above the file's hash threshold the expected result is the value count and the lowercase hex
/// MD5 of the sorted values, each followed by a newline.</item>
/// </list>
/// </summary>
internal static class SltValues
{
    /// <summary>Render one cell by its column letter. <paramref name="type"/> is the cell's SQL type
    /// (needed for a DECIMAL's scale).</summary>
    public static string Render(object? cell, char letter, SqlType type)
    {
        if (cell is null)
        {
            return "NULL";
        }

        return letter switch
        {
            'I' => Integer(cell, type),
            'R' => Real(cell, type).ToString("F3", CultureInfo.InvariantCulture),
            'T' => Text(cell, type),
            _ => throw new FormatException($"unknown column type letter '{letter}'"),
        };
    }

    private static string Integer(object cell, SqlType type) => cell switch
    {
        bool b => b ? "1" : "0",
        int or long or short or sbyte or byte => Convert.ToInt64(cell, CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture),
        double d => Truncate(d),
        float f => Truncate(f),
        Decimal128 m when type is SqlDecimalType dt => BigInteger.Divide(ToBig(m.Mantissa), BigInteger.Pow(10, dt.Scale)).ToString(CultureInfo.InvariantCulture),
        // JDBC's getLong on a text that is not a number: hydromatic writes 0.
        _ => long.TryParse(Text(cell, type), NumberStyles.Integer, CultureInfo.InvariantCulture, out var l) ? l.ToString(CultureInfo.InvariantCulture) : "0",
    };

    private static string Truncate(double d) =>
        double.IsNaN(d) ? "0" : Math.Truncate(d) switch
        {
            >= 9.2233720368547758E+18 => long.MaxValue.ToString(CultureInfo.InvariantCulture),
            <= -9.2233720368547758E+18 => long.MinValue.ToString(CultureInfo.InvariantCulture),
            var t => ((long)t).ToString(CultureInfo.InvariantCulture),
        };

    private static double Real(object cell, SqlType type) => cell switch
    {
        bool b => b ? 1 : 0,
        double d => d,
        float f => f,
        int or long or short or sbyte or byte => Convert.ToDouble(cell, CultureInfo.InvariantCulture),
        Decimal128 m when type is SqlDecimalType dt => double.Parse(
            RandomPrograms.DuckDbReference.ExactText(m.Mantissa, dt.Scale, normalize: false), CultureInfo.InvariantCulture),
        _ => double.TryParse(Text(cell, type), NumberStyles.Float, CultureInfo.InvariantCulture, out var d) ? d : 0,
    };

    private static string Text(object cell, SqlType type)
    {
        var s = cell switch
        {
            string str => str,
            Utf8String u => u.ToString(),
            bool b => b ? "TRUE" : "FALSE",
            Decimal128 m when type is SqlDecimalType dt => RandomPrograms.DuckDbReference.ExactText(m.Mantissa, dt.Scale, normalize: false),
            double d => d.ToString("R", CultureInfo.InvariantCulture),
            _ => Convert.ToString(cell, CultureInfo.InvariantCulture) ?? "",
        };
        if (s.Length == 0)
        {
            return "(empty)";
        }

        var sb = new StringBuilder(s.Length);
        foreach (var ch in s)
        {
            sb.Append(ch is < ' ' or > '~' ? '@' : ch);
        }

        return sb.ToString();
    }

    private static BigInteger ToBig(Int128 v) => BigInteger.Parse(v.ToString(CultureInfo.InvariantCulture), CultureInfo.InvariantCulture);

    /// <summary>Order the rendered rows as the query's sort mode says, and flatten them to values.</summary>
    public static List<string> Sorted(IReadOnlyList<string[]> rows, SltSort sort)
    {
        switch (sort)
        {
            case SltSort.RowSort:
                var sortedRows = rows.ToList();
                sortedRows.Sort(CompareRows);
                return sortedRows.SelectMany(r => r).ToList();
            case SltSort.ValueSort:
                var values = rows.SelectMany(r => r).ToList();
                values.Sort(StringComparer.Ordinal);
                return values;
            default:
                return rows.SelectMany(r => r).ToList();
        }
    }

    internal static int CompareRows(string[] x, string[] y)
    {
        for (var i = 0; i < Math.Min(x.Length, y.Length); i++)
        {
            var c = string.CompareOrdinal(x[i], y[i]);
            if (c != 0)
            {
                return c;
            }
        }

        return x.Length.CompareTo(y.Length);
    }

    /// <summary>The MD5 sqllogictest writes for a hashed result: every value followed by a newline.</summary>
    public static string Hash(IEnumerable<string> values)
    {
        var sb = new StringBuilder();
        foreach (var v in values)
        {
            sb.Append(v).Append('\n');
        }

#pragma warning disable CA5351 // MD5 is the format's checksum, not a security use.
        var digest = MD5.HashData(Encoding.UTF8.GetBytes(sb.ToString()));
#pragma warning restore CA5351
        return Convert.ToHexStringLower(digest);
    }
}
