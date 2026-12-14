// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Text;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>
/// Exact, type-tagged cell and row keys for comparing engine outputs. Nothing is rounded: a
/// cell's key is its equality class under the engine's own row equality. Doubles compare by
/// bits, except that -0.0 is 0.0 and every NaN is one value (StructuralRowHash.Canonical, as
/// Feldera's F64: a Z-set keeps whichever representative it saw first). Decimals compare by
/// their text, scale included.
/// </summary>
internal static class Cells
{
    public static string Key(object? v) => v switch
    {
        null => "∅",
        bool b => b ? "true" : "false",
        int or long or short or sbyte or byte => "n" + Convert.ToInt64(v, CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture),
        // The engine's row equality for DOUBLE (StructuralRowHash.Canonical, as Feldera's F64):
        // -0.0 is 0.0 and every NaN is one value; otherwise bit-exact.
        double d => "d" + StructuralRowHash.Canonical(d).ToString("R", CultureInfo.InvariantCulture),
        float f => float.IsNaN(f) ? "fNaN" : "f" + f.ToString("R", CultureInfo.InvariantCulture),
        string s => "s'" + s + "'",
        Utf8String u => "s'" + u + "'",
        Date32 d => "D" + d.Days.ToString(CultureInfo.InvariantCulture),
        Timestamp t => "T" + t.Microseconds.ToString(CultureInfo.InvariantCulture),
        Time64 t => "t" + t.Microseconds.ToString(CultureInfo.InvariantCulture),
        Interval i => "I" + i.Months.ToString(CultureInfo.InvariantCulture) + "m" + i.Micros.ToString(CultureInfo.InvariantCulture),
        _ => v.GetType().Name + ":" + Convert.ToString(v, CultureInfo.InvariantCulture),
    };

    public static string RowKey(IReadOnlyList<object?> row)
    {
        var sb = new StringBuilder("(");
        for (var i = 0; i < row.Count; i++)
        {
            if (i > 0)
            {
                sb.Append(", ");
            }

            sb.Append(Key(row[i]));
        }

        return sb.Append(')').ToString();
    }

    public static string Show(object? v) => v switch
    {
        null => "NULL",
        string s => "'" + s + "'",
        Utf8String u when !System.Text.Unicode.Utf8.IsValid(u.Span) => "invalid UTF-8 " + Convert.ToHexString(u.Span),
        Utf8String u => "'" + u + "'",
        double d => d.ToString("R", CultureInfo.InvariantCulture),
        Date32 d when d.Days is < TemporalRange.MinDays or > TemporalRange.MaxDays => $"DATE ({d.Days} days, out of range)",
        Date32 d => "DATE " + d.ToDateOnly().ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
        Timestamp t when t.Microseconds is < TemporalRange.MinMicros or > TemporalRange.MaxMicros => $"TIMESTAMP ({t.Microseconds} µs, out of range)",
        Time64 t when !DbspNet.Sql.Compiler.IngestValidation.InDay(t.Microseconds) => $"TIME ({t.Microseconds} µs, out of range)",
        _ => Convert.ToString(v, CultureInfo.InvariantCulture) ?? "?",
    };

    /// <summary>A Z-set as a sorted map of row key → weight (zero weights dropped, equal keys summed).</summary>
    public static SortedDictionary<string, long> Canonical(ZSet<StructuralRow, Z64> z)
    {
        var map = new SortedDictionary<string, long>(StringComparer.Ordinal);
        foreach (var kv in z)
        {
            var cells = new object?[kv.Key.Count];
            for (var i = 0; i < cells.Length; i++)
            {
                cells[i] = kv.Key[i];
            }

            Add(map, RowKey(cells), kv.Value.Value);
        }

        return Drop(map);
    }

    public static SortedDictionary<string, long> Canonical(IEnumerable<(object?[] Values, long Weight)> rows)
    {
        var map = new SortedDictionary<string, long>(StringComparer.Ordinal);
        foreach (var (values, weight) in rows)
        {
            Add(map, RowKey(values), weight);
        }

        return Drop(map);
    }

    public static void AddInto(SortedDictionary<string, long> into, SortedDictionary<string, long> delta)
    {
        foreach (var (k, w) in delta)
        {
            Add(into, k, w);
        }

        foreach (var k in into.Where(kv => kv.Value == 0).Select(kv => kv.Key).ToList())
        {
            into.Remove(k);
        }
    }

    private static void Add(SortedDictionary<string, long> map, string key, long w) =>
        map[key] = map.GetValueOrDefault(key) + w;

    private static SortedDictionary<string, long> Drop(SortedDictionary<string, long> map)
    {
        foreach (var k in map.Where(kv => kv.Value == 0).Select(kv => kv.Key).ToList())
        {
            map.Remove(k);
        }

        return map;
    }

    /// <summary>The rows on which two canonical Z-sets differ, for a failure message.</summary>
    public static string Diff(SortedDictionary<string, long> expected, SortedDictionary<string, long> actual, int max = 12)
    {
        var lines = new List<string>();
        foreach (var k in expected.Keys.Union(actual.Keys).OrderBy(k => k, StringComparer.Ordinal))
        {
            var e = expected.GetValueOrDefault(k);
            var a = actual.GetValueOrDefault(k);
            if (e != a)
            {
                lines.Add($"    {k}: expected x{e}, got x{a}");
            }
        }

        var shown = lines.Take(max).ToList();
        if (lines.Count > max)
        {
            shown.Add($"    … {lines.Count - max} more");
        }

        return string.Join("\n", shown);
    }

    public static bool Same(SortedDictionary<string, long> x, SortedDictionary<string, long> y) =>
        x.Count == y.Count && x.All(kv => y.TryGetValue(kv.Key, out var w) && w == kv.Value);
}
