// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Text.RegularExpressions;

namespace DbspNet.Tests.EndToEnd.SqlLogicTest;

/// <summary>
/// One reason a query is skipped. <see cref="Reference"/> says where the reason is written down: a
/// <c>docs/skipped.md</c> entry (<see cref="SkippedAnchor"/> is text that entry contains, checked by
/// <c>SltGateTests</c>), or a dialect difference, described in place. <see cref="Pattern"/> matches the
/// engine's refusal; only a refusal (the query does not compile) is ever classified, never a wrong answer
/// or a runtime error. <see cref="SqlPattern"/>, when set, must match the query's SQL too.
/// </summary>
internal sealed record SltClass(string Name, string Reference, string? SkippedAnchor, Regex? Pattern, Regex? SqlPattern = null);

/// <summary>Skip classes. Each names where its reason is written down.</summary>
internal static class SltClasses
{
    /// <summary>The record's own <c>skipif</c> / <c>onlyif</c> excludes postgresql (the corpus's choice).</summary>
    public const string Condition = "slt-condition";

    /// <summary>The widest join the plan builds is a cross product too large to run (<see cref="SltJoinCost"/>).</summary>
    public const string JoinReordering = "join-reordering";

    private static Regex R(string pattern) => new(pattern, RegexOptions.CultureInvariant);

    public static readonly IReadOnlyList<SltClass> All =
    [
        new(Condition, "dialect: the file's own skipif/onlyif excludes postgresql, the dialect we answer to", null, null),
        new(JoinReordering, "docs/skipped.md, Compiler: join reordering is deferred, so a comma join of many tables is a cross product", "join reordering", null),
        new("aggregate-distinct", "docs/skipped.md, Aggregate functions: DISTINCT on aggregates other than COUNT, MIN and MAX",
            "`DISTINCT` on non-COUNT aggregates", R(@"DISTINCT is not supported for (SUM|AVG)")),
        new(AvgType, "dialect: AVG of an INTEGER is DOUBLE here, as in DuckDB (PostgreSQL: NUMERIC); Calcite, so Feldera, types it INTEGER, which is what the corpus's answers need where an AVG sits in a COALESCE beside integers. Classified only when the query with AVG(x) as SUM(x) / COUNT(x) passes", null, null),
        new(DivisionByZero, "dialect: an integer division by zero is an error, as in PostgreSQL and Feldera (sqllib's div panics); SQLite, the corpus's reference, answers NULL", null, null),
        new(IntegerOverflow, "dialect: INTEGER is 32 bits and an overflow is an error, as in PostgreSQL and Feldera (sqllib's checked arithmetic panics); SQLite computes in 64 bits (and then floats)", null, null),
        new("non-equi-correlation", "docs/skipped.md, Query constructs: a correlated subquery whose correlation is not outer.col = inner.col",
            "Non-equi correlation (`outer.col > inner.col`)", R(@"only equi-correlation predicates")),

        // A correlated scalar subquery the decorrelator cannot shape: in the corpus, one whose only
        // correlation is non-equi (x.b < t1.b), so the inner aggregate has no equi-filter to group by.
        new("non-equi-correlation", "docs/skipped.md, Query constructs: a correlated subquery whose correlation is not outer.col = inner.col",
            "Non-equi correlation (`outer.col > inner.col`)", R(@"correlated scalar subquery's inner aggregate must filter the input directly"),
            R(@"\w+\.\w+\s*(<>|<=|>=|<|>)\s*\w+\.\w+")),
    ];

    /// <summary>A wrong answer that AVG typed as Calcite types it corrects (<see cref="SltDialect.AvgAsCalcite"/>).</summary>
    public const string AvgType = "avg-type";

    /// <summary>A division by zero the batch evaluator raises too.</summary>
    public const string DivisionByZero = "division-by-zero";

    /// <summary>An integer overflow the batch evaluator raises too.</summary>
    public const string IntegerOverflow = "integer-overflow";

    public static SltClass Get(string name) => All.First(c => c.Name == name);

    /// <summary>
    /// The class of a runtime error that the engine and the batch evaluator both raise in the program
    /// <paramref name="sql"/> (its tables, views and the query), or null. Only the two errors where SQLite (the corpus's reference) answers
    /// and PostgreSQL and Feldera raise.
    /// </summary>
    public static string? ClassifyError(Exception root, string sql) => root switch
    {
        DivideByZeroException => DivisionByZero,
        OverflowException o when IsIntegerOverflow(o, sql) => IntegerOverflow,
        _ => null,
    };

    private static readonly Regex Decimal = new(@"\b(DECIMAL|NUMERIC)\b", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    /// <summary>
    /// Whether <paramref name="o"/> is an integer overflow: raised by checked integer arithmetic in a
    /// compiled expression (the first frame past the runtime's throw helper is the expression's dynamic
    /// method) or by a checked conversion to an integer (<c>Math.ConvertToInt32Checked</c> and kin), in a
    /// query with no DECIMAL. Other overflows the engine raises are not SQLite's 64-bit arithmetic: a
    /// DECIMAL's (from <c>Int128</c> in the decimal library), REAL's, TIMESTAMP's and BIGINT text input's
    /// (each with its own message).
    /// </summary>
    internal static bool IsIntegerOverflow(OverflowException o, string sql)
    {
        if (Decimal.IsMatch(sql) || o.Message != new OverflowException().Message)
        {
            return false;
        }

        var frame = new System.Diagnostics.StackTrace(o, false).GetFrames()
            .Select(f => f.GetMethod())
            .FirstOrDefault(m => m?.DeclaringType?.Name is not ("ThrowHelper" or "ThrowHelpers"));
        return frame is not null
            && (frame.DeclaringType is null
                || (frame.DeclaringType == typeof(Math) && frame.Name.StartsWith("ConvertToInt", StringComparison.Ordinal)));
    }

    /// <summary>The class of the engine's refusal <paramref name="error"/> of <paramref name="sql"/>, or null
    /// when none applies.</summary>
    public static string? Classify(string error, string sql) =>
        All.FirstOrDefault(c => c.Pattern is not null && c.Pattern.IsMatch(error) && (c.SqlPattern is null || c.SqlPattern.IsMatch(sql)))?.Name;
}
