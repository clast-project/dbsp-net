// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

/// <summary>
/// <c>CAST(text AS DOUBLE / REAL)</c> reads plain or exponent notation, with no group separators:
/// <c>'1,5'</c> is a <see cref="FormatException"/> that fails the step, and <c>TRY_CAST</c> gives NULL,
/// as in PostgreSQL, DuckDB and Feldera. The parse allowed a group separator anywhere in the integer
/// part (.NET's <c>AllowThousands</c>), so <c>'1,5'</c> was 15.
/// </summary>
public class FloatTextCastTests
{
    private static readonly string[] Ddl = ["CREATE TABLE s (k INT NOT NULL, x VARCHAR NOT NULL)"];

    public enum CastPath
    {
        Query,
        Structural,
        Program,
    }

    public static TheoryData<CastPath, SqlDialect, string, string> Separators()
    {
        var data = new TheoryData<CastPath, SqlDialect, string, string>();
        foreach (var path in Enum.GetValues<CastPath>())
        {
            foreach (var dialect in Enum.GetValues<SqlDialect>())
            {
                foreach (var type in new[] { "DOUBLE", "REAL" })
                {
                    foreach (var text in new[] { "1,5", "1,000.5", "-12,345", "1,5e2" })
                    {
                        data.Add(path, dialect, type, text);
                    }
                }
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Separators))]
    public void AGroupSeparator_IsNoNumber(CastPath path, SqlDialect dialect, string type, string text)
    {
        var e = Record.Exception(() => Run($"SELECT k, CAST(x AS {type}) AS v FROM s", path, dialect, text));
        Assert.IsType<FormatException>(e is AggregateException { InnerExceptions: [var first, ..] } ? first : e);

        var tried = Run($"SELECT k, TRY_CAST(x AS {type}) AS v FROM s", path, dialect, text);
        Assert.Null(Assert.Single(tried)[1]);
    }

    [Theory]
    [InlineData(CastPath.Query)]
    [InlineData(CastPath.Structural)]
    [InlineData(CastPath.Program)]
    public void PlainAndExponentNotation_StillParse(CastPath path)
    {
        foreach (var (text, value) in new[] { ("1.5", 1.5), (" -2.5e3 ", -2500.0), ("+7", 7.0), (".25", 0.25), ("1E-2", 0.01) })
        {
            Assert.Equal(value, Assert.Single(Run("SELECT k, CAST(x AS DOUBLE) AS v FROM s", path, SqlDialect.Default, text))[1]);
            Assert.Equal((float)value, Assert.Single(Run("SELECT k, CAST(x AS REAL) AS v FROM s", path, SqlDialect.Default, text))[1]);
        }
    }

    [Theory]
    [InlineData("1,5")]
    [InlineData(",5")]
    [InlineData("1,")]
    [InlineData("1,,2.5")]
    public void TheParsers_RefuseAGroupSeparator(string text)
    {
        Assert.Throws<FormatException>(() => SqlCasts.ParseDouble(text));
        Assert.Throws<FormatException>(() => SqlCasts.ParseSingle(text));
        Assert.Throws<FormatException>(() => SqlCasts.ParseDoubleUtf8(Utf8String.Of(text)));
        Assert.Throws<FormatException>(() => SqlCasts.ParseSingleUtf8(Utf8String.Of(text)));
    }

    private static List<object?[]> Run(string query, CastPath path, SqlDialect dialect, string text)
    {
        if (path == CastPath.Program)
        {
            var program = SqlProgram.Compile([.. Ddl, "CREATE VIEW v AS " + query], new HashSet<string>(StringComparer.Ordinal) { "v" }, dialect: dialect);
            program.Table("s").Insert(1, text);
            program.Step();
            return [.. program.Outputs["v"].CurrentView.Select(e => e.Key.ToArray())];
        }

        var prior = SqlDialectMode.Dialect;
        SqlDialectMode.Dialect = dialect;
        LogicalPlan plan;
        try
        {
            var resolver = new Resolver(new Catalog());
            resolver.Resolve(Parser.ParseStatement(Ddl[0]));
            plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
        }
        finally
        {
            SqlDialectMode.Dialect = prior;
        }

        var q = PlanToCircuit.Compile(plan, options: new CompileOptions { ShareArrangements = path == CastPath.Structural });
        q.Table("s").Insert(1, text);
        q.Step();
        return [.. q.Current.Select(e => e.Key.ToArray())];
    }
}
