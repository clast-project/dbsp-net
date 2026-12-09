// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Tests.EndToEnd.SqlLogicTest;

/// <summary>How a query's expected values are ordered before they are compared.</summary>
internal enum SltSort
{
    /// <summary>In the order the query returns them (its ORDER BY).</summary>
    NoSort,

    /// <summary>Rows sorted, comparing their rendered values left to right as strings.</summary>
    RowSort,

    /// <summary>Every value sorted on its own, ignoring rows.</summary>
    ValueSort,
}

/// <summary>One record of a sqllogictest file, located by its first line (1-based).</summary>
internal abstract record SltRecord(int Line);

/// <summary><c>statement ok</c> or <c>statement error</c>.</summary>
internal sealed record SltStatement(int Line, string Sql, bool ExpectError) : SltRecord(Line);

/// <summary>
/// <c>query &lt;types&gt; &lt;sort&gt; [label]</c>: <see cref="Types"/> has one letter per column
/// (I integer, R real, T text). The expected result is either the list of values
/// (<see cref="Values"/>) or, above the file's hash threshold, a value count and the MD5 of the values.
/// </summary>
internal sealed record SltQuery(
    int Line,
    string Sql,
    string Types,
    SltSort Sort,
    string? Label,
    IReadOnlyList<string>? Values,
    int HashedCount,
    string? Hash) : SltRecord(Line)
{
    public int ExpectedValueCount => Values?.Count ?? HashedCount;
}

/// <summary>A record whose <c>skipif</c> / <c>onlyif</c> conditions exclude the dialect we answer to.</summary>
internal sealed record SltExcluded(int Line, bool IsQuery, string Condition) : SltRecord(Line);

/// <summary>
/// A parsed sqllogictest file (the SQLite format, as Feldera's runner and net.hydromatic:sql-logic-test
/// read it). Conditions are applied as Feldera applies them (hydromatic's <c>PostgresPolicy</c>): a record
/// runs unless it is <c>skipif postgresql</c>, or <c>onlyif</c> a dialect other than postgresql.
/// <c>halt</c> ends the file when its conditions admit it.
/// </summary>
internal sealed class SltFile
{
    /// <summary>The dialect name we answer to in <c>skipif</c> / <c>onlyif</c> (Feldera's choice).</summary>
    public const string Dialect = "postgresql";

    private SltFile(string name, IReadOnlyList<SltRecord> records)
    {
        Name = name;
        Records = records;
    }

    /// <summary>The file's path relative to the corpus root, with forward slashes (e.g. <c>select1.test</c>).</summary>
    public string Name { get; }

    public IReadOnlyList<SltRecord> Records { get; }

    public static SltFile Parse(string name, string text)
    {
        var lines = text.Replace("\r\n", "\n", StringComparison.Ordinal).Split('\n');
        var records = new List<SltRecord>();
        var conditions = new List<(bool Skip, string Dialect)>();
        var i = 0;
        while (i < lines.Length)
        {
            var line = lines[i].Trim();
            if (line.Length == 0 || line.StartsWith('#'))
            {
                i++;
                continue;
            }

            var words = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
            switch (words[0])
            {
                case "skipif":
                case "onlyif":
                    conditions.Add((words[0] == "skipif", words[1]));
                    i++;
                    continue;
                case "hash-threshold":
                    // Only how the expected results were written: above the threshold they are a hash.
                    i++;
                    continue;
                case "halt":
                    i++;
                    if (Admits(conditions))
                    {
                        return new SltFile(name, records);
                    }

                    conditions.Clear();
                    continue;
                case "statement":
                {
                    var first = i + 1;
                    i++;
                    var sql = ReadSql(lines, ref i);
                    records.Add(Admits(conditions)
                        ? new SltStatement(first, sql, words.Length > 1 && words[1] == "error")
                        : new SltExcluded(first, false, Describe(conditions)));
                    conditions.Clear();
                    continue;
                }

                case "query":
                {
                    var first = i + 1;
                    var types = words.Length > 1 ? words[1] : throw new FormatException($"{name}:{first}: query without column types");
                    var sort = words.Length > 2 ? ParseSort(words[2], name, first) : SltSort.NoSort;
                    var label = words.Length > 3 ? words[3] : null;
                    i++;
                    var sql = ReadSql(lines, ref i);
                    List<string>? values = null;
                    var hashedCount = 0;
                    string? hash = null;
                    if (i < lines.Length && lines[i].Trim() == "----")
                    {
                        i++;
                        var results = new List<string>();
                        while (i < lines.Length && lines[i].Trim().Length > 0)
                        {
                            results.Add(lines[i].Trim());
                            i++;
                        }

                        if (results.Count == 1 && results[0].Contains(" values hashing to ", StringComparison.Ordinal))
                        {
                            var parts = results[0].Split(' ');
                            hashedCount = int.Parse(parts[0], System.Globalization.CultureInfo.InvariantCulture);
                            hash = parts[^1];
                        }
                        else
                        {
                            values = SplitRows(results, types.Length);
                        }
                    }
                    else
                    {
                        values = [];
                    }

                    records.Add(Admits(conditions)
                        ? new SltQuery(first, sql, types, sort, label, values, hashedCount, hash)
                        : new SltExcluded(first, true, Describe(conditions)));
                    conditions.Clear();
                    continue;
                }

                default:
                    throw new FormatException($"{name}:{i + 1}: unexpected line '{line}'");
            }
        }

        return new SltFile(name, records);
    }

    /// <summary>Feldera's (hydromatic's <c>PostgresPolicy</c>) reading of a record's conditions.</summary>
    internal static bool Admits(IReadOnlyList<(bool Skip, string Dialect)> conditions)
    {
        if (conditions.Any(c => c.Skip && c.Dialect == Dialect))
        {
            return false;
        }

        var only = conditions.Where(c => !c.Skip).ToList();
        return only.Count == 0 || only.Any(c => c.Dialect == Dialect);
    }

    private static string Describe(IReadOnlyList<(bool Skip, string Dialect)> conditions) =>
        string.Join(", ", conditions.Select(c => (c.Skip ? "skipif " : "onlyif ") + c.Dialect));

    private static SltSort ParseSort(string word, string name, int line) => word switch
    {
        "nosort" => SltSort.NoSort,
        "rowsort" => SltSort.RowSort,
        "valuesort" => SltSort.ValueSort,
        _ => throw new FormatException($"{name}:{line}: unknown sort mode '{word}'"),
    };

    private static string ReadSql(string[] lines, ref int i)
    {
        var sql = new List<string>();
        while (i < lines.Length)
        {
            var l = lines[i].Trim();
            if (l.Length == 0 || l == "----")
            {
                break;
            }

            sql.Add(lines[i].TrimEnd());
            i++;
        }

        return string.Join("\n", sql);
    }

    /// <summary>
    /// The expected values. SQLite's files put one value per line, and a value may hold spaces
    /// (select5's <c>table t29 row 6</c>); a hand-written file may put a row per line, values separated by
    /// spaces. Lines are split only when they cannot be one value each (their count is not a multiple of
    /// the columns) and every line then has one value per column.
    /// </summary>
    internal static List<string> SplitRows(List<string> lines, int columns)
    {
        if (columns > 1 && lines.Count % columns != 0 && lines.All(l => l.Split(' ', StringSplitOptions.RemoveEmptyEntries).Length == columns))
        {
            return lines.SelectMany(l => l.Split(' ', StringSplitOptions.RemoveEmptyEntries)).ToList();
        }

        return lines;
    }
}
