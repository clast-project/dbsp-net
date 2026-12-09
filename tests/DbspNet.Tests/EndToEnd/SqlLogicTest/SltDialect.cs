// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Text;
using System.Text.RegularExpressions;

namespace DbspNet.Tests.EndToEnd.SqlLogicTest;

/// <summary>
/// Spelling rewrites from the corpus's SQL to ours. Each changes how something is written, never what it
/// means; a difference in meaning is a class in <see cref="SltClasses"/>, not a rewrite.
/// </summary>
internal static class SltDialect
{
    /// <summary>The one-row table a SELECT without FROM reads (<see cref="FromOneRow"/>).</summary>
    public const string OneRow = "slt_one";

    public static string Statement(string sql) => Trim(sql);

    private static readonly Regex Avg = new(@"\bAVG\s*\(", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
    private static readonly Regex LeadingAll = new(@"^\s*ALL\b", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    /// <summary>
    /// <paramref name="sql"/> with every <c>AVG(x)</c> typed as Calcite (so Feldera) types it, the type of
    /// its argument: <c>(SUM(x) / COUNT(x))</c>, which divides as <c>x</c>'s type does. Not a rewrite the
    /// gate passes a query with: it only confirms that a wrong answer is the AVG typing difference
    /// (<see cref="SltClasses.AvgType"/>). Null when there is no AVG.
    /// </summary>
    public static string? AvgAsCalcite(string sql)
    {
        var any = false;
        var at = 0;
        while (Avg.Match(sql, at) is { Success: true } m)
        {
            var open = m.Index + m.Length - 1;
            var depth = 0;
            var close = -1;
            for (var i = open; i < sql.Length && close < 0; i++)
            {
                if (sql[i] == '\'')
                {
                    i = sql.IndexOf('\'', i + 1);
                    if (i < 0)
                    {
                        return null;
                    }
                }
                else if (sql[i] == '(')
                {
                    depth++;
                }
                else if (sql[i] == ')' && --depth == 0)
                {
                    close = i;
                }
            }

            if (close < 0)
            {
                return null;
            }

            var arg = sql[(open + 1)..close];
            if (Regex.IsMatch(arg, @"^\s*DISTINCT\b", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant))
            {
                at = close;
                continue;
            }

            arg = LeadingAll.Replace(arg, "");
            var replacement = $"( SUM ( {arg} ) / COUNT ( {arg} ) )";
            sql = sql[..m.Index] + replacement + sql[(close + 1)..];
            at = m.Index + replacement.Length;
            any = true;
        }

        return any ? sql : null;
    }

    public static string Query(string sql) => FromOneRow(Trim(sql));

    private static string Trim(string sql) => sql.Trim().TrimEnd(';').Trim();

    private static readonly Regex TopLevelWord = new(
        @"\b(SELECT|FROM|WHERE|GROUP|HAVING|ORDER|LIMIT|UNION|EXCEPT|INTERSECT)\b",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    /// <summary>
    /// <c>from-less-select</c>: a SELECT without FROM reads one row with no columns (SQL's reading, and
    /// Feldera's, as Calcite's single-row VALUES). The engine has no FROM-less SELECT (docs/skipped.md), so
    /// each such SELECT arm reads <see cref="OneRow"/>, a table holding one row that nothing else reads.
    /// The row goes through the change stream like any other, so it is inserted, retracted and reinserted.
    /// </summary>
    internal static string FromOneRow(string sql)
    {
        var masked = Mask(sql);
        var words = TopLevelWord.Matches(masked).Select(m => (m.Index, Word: m.Value.ToUpperInvariant())).ToList();
        var sb = new StringBuilder(sql);
        // Walk the arms backwards so earlier insert positions stay valid.
        var inserts = new List<int>();
        for (var i = 0; i < words.Count; i++)
        {
            if (words[i].Word != "SELECT")
            {
                continue;
            }

            var end = words.FindIndex(i + 1, w => w.Word is "SELECT" or "UNION" or "EXCEPT" or "INTERSECT");
            var arm = words.GetRange(i + 1, (end < 0 ? words.Count : end) - i - 1);
            if (arm.Any(w => w.Word == "FROM"))
            {
                continue;
            }

            var tail = arm.FirstOrDefault(w => w.Word is "WHERE" or "GROUP" or "HAVING" or "ORDER" or "LIMIT");
            var at = tail.Word is not null ? tail.Index : end < 0 ? sql.Length : words[end].Index;
            inserts.Add(at);
        }

        foreach (var at in inserts.OrderByDescending(x => x))
        {
            var before = at > 0 && !char.IsWhiteSpace(sql[at - 1]) ? " " : "";
            sb.Insert(at, $"{before}FROM {OneRow} ");
        }

        return sb.ToString().TrimEnd();
    }

    /// <summary>The SQL with string literals and everything inside parentheses blanked, so that a keyword
    /// match is a top-level keyword at the same position.</summary>
    private static string Mask(string sql)
    {
        var chars = sql.ToCharArray();
        var depth = 0;
        var quoted = false;
        for (var i = 0; i < chars.Length; i++)
        {
            var ch = chars[i];
            if (quoted)
            {
                quoted = ch != '\'';
                chars[i] = ' ';
                continue;
            }

            switch (ch)
            {
                case '\'':
                    quoted = true;
                    chars[i] = ' ';
                    continue;
                case '(':
                    depth++;
                    chars[i] = ' ';
                    continue;
                case ')':
                    depth--;
                    chars[i] = ' ';
                    continue;
            }

            if (depth > 0)
            {
                chars[i] = ' ';
            }
        }

        return new string(chars);
    }

    /// <summary>Split the text after <c>VALUES</c> into its tuples, and each tuple into its expressions.</summary>
    public static List<List<string>> Tuples(string text)
    {
        var tuples = new List<List<string>>();
        var i = 0;
        while (i < text.Length)
        {
            if (char.IsWhiteSpace(text[i]) || text[i] == ',')
            {
                i++;
                continue;
            }

            if (text[i] != '(')
            {
                throw new FormatException("VALUES: expected '(' at: " + text[i..]);
            }

            i++;
            var items = new List<string>();
            var current = new StringBuilder();
            var depth = 0;
            while (true)
            {
                if (i >= text.Length)
                {
                    throw new FormatException("VALUES: unbalanced parentheses");
                }

                var ch = text[i];
                if (ch == '\'')
                {
                    // A string literal, '' escaping a quote.
                    current.Append(ch);
                    i++;
                    while (i < text.Length)
                    {
                        current.Append(text[i]);
                        if (text[i] == '\'')
                        {
                            if (i + 1 < text.Length && text[i + 1] == '\'')
                            {
                                current.Append('\'');
                                i += 2;
                                continue;
                            }

                            i++;
                            break;
                        }

                        i++;
                    }

                    continue;
                }

                if (ch == '(')
                {
                    depth++;
                }
                else if (ch == ')')
                {
                    if (depth == 0)
                    {
                        items.Add(current.ToString().Trim());
                        i++;
                        break;
                    }

                    depth--;
                }
                else if (ch == ',' && depth == 0)
                {
                    items.Add(current.ToString().Trim());
                    current.Clear();
                    i++;
                    continue;
                }

                current.Append(ch);
                i++;
            }

            tuples.Add(items);
        }

        return tuples;
    }
}
