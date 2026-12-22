// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

/// <summary>
/// <c>NULLIF(a, b)</c> of a string and a number, with numeric-string coercion on, is
/// <c>CASE WHEN a = b THEN NULL ELSE a END</c>: the string is read as a number as the dialect reads
/// text, and <c>a</c> comes back as written. The call resolved, but the compilers asked for the
/// comparison type again after <see cref="SqlProgram.Resolve"/> had restored the coercion switch, so
/// it failed to compile ("types VARCHAR and INTEGER NOT NULL are not comparable").
/// </summary>
public class NullIfCoercionTests
{
    private static readonly string[] Ddl = ["CREATE TABLE n (id INT NOT NULL, s VARCHAR, k INT)"];

    public enum CompilePath
    {
        Query,
        Structural,
        Program,
    }

    public static TheoryData<CompilePath, SqlDialect, string, string> Cases()
    {
        (string NullIf, string Case)[] pairs =
        [
            ("NULLIF(s, 5)", "CASE WHEN s = 5 THEN NULL ELSE s END"),
            ("NULLIF(5, s)", "CASE WHEN 5 = s THEN NULL ELSE 5 END"),
            ("NULLIF(k, '5')", "CASE WHEN k = '5' THEN NULL ELSE k END"),
            ("NULLIF(s, k)", "CASE WHEN s = k THEN NULL ELSE s END"),
        ];
        var data = new TheoryData<CompilePath, SqlDialect, string, string>();
        foreach (var path in Enum.GetValues<CompilePath>())
        {
            foreach (var dialect in Enum.GetValues<SqlDialect>())
            {
                foreach (var (nullIf, caseWhen) in pairs)
                {
                    data.Add(path, dialect, nullIf, caseWhen);
                }
            }
        }

        return data;
    }

    /// <summary>NULLIF gives what its CASE gives, on each path and in each dialect.</summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public void NullIfOfAStringAndANumber_IsItsCase(CompilePath path, SqlDialect dialect, string nullIf, string caseWhen)
    {
        object?[][] rows = [[1, "5", 5], [2, "6", 5], [3, " 7 ", 7], [4, null, 5], [5, "5", null]];
        var got = Run($"SELECT id, {nullIf} AS v FROM n", path, dialect, rows);
        Assert.Equal(Run($"SELECT id, {caseWhen} AS v FROM n", path, dialect, rows), got);
        Assert.Equal(5, got.Count);
    }

    /// <summary>Text that is a number only to the default dialect ('5.0', rounded) is one to NULLIF there; the
    /// Feldera dialect reads an integer strictly, so NULLIF fails the step, as the comparison does.</summary>
    [Theory]
    [InlineData(CompilePath.Query)]
    [InlineData(CompilePath.Structural)]
    [InlineData(CompilePath.Program)]
    public void TheTextIsRead_AsTheDialectReadsIt(CompilePath path)
    {
        object?[][] rows = [[1, "5.0", 5]];
        Assert.Equal(["1|NULL"], Run("SELECT id, NULLIF(s, 5) AS v FROM n", path, SqlDialect.Default, rows));
        Assert.IsType<FormatException>(Record.Exception(() => Run("SELECT id, NULLIF(s, 5) AS v FROM n", path, SqlDialect.Feldera, rows)));
        Assert.IsType<FormatException>(Record.Exception(() => Run("SELECT id, s = 5 AS v FROM n", path, SqlDialect.Feldera, rows)));
    }

    private static List<string> Run(string query, CompilePath path, SqlDialect dialect, object?[][] rows)
    {
        List<object?[]> view;
        if (path == CompilePath.Program)
        {
            var program = SqlProgram.Compile(
                [.. Ddl, "CREATE VIEW v AS " + query], new HashSet<string>(StringComparer.Ordinal) { "v" },
                numericStringCoercion: true, dialect: dialect);
            foreach (var row in rows)
            {
                program.Table("n").Insert(row);
            }

            program.Step();
            view = [.. program.Outputs["v"].CurrentView.Select(e => e.Key.ToArray())];
        }
        else
        {
            // Resolved under the switches, compiled after they are restored, as SqlProgram does.
            var priorCoercion = NumericStringCoercionMode.Enabled;
            var priorDialect = SqlDialectMode.Dialect;
            NumericStringCoercionMode.Enabled = true;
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
                NumericStringCoercionMode.Enabled = priorCoercion;
                SqlDialectMode.Dialect = priorDialect;
            }

            var q = PlanToCircuit.Compile(plan, options: new CompileOptions { ShareArrangements = path == CompilePath.Structural, StoredOutput = true });
            foreach (var row in rows)
            {
                q.Table("n").Insert(row);
            }

            q.Step();
            view = [.. q.CurrentView.Select(e => e.Key.ToArray())];
        }

        return [.. view.Select(r => string.Join("|", r.Select(c => c is null ? "NULL" : Convert.ToString(c, CultureInfo.InvariantCulture)))).Order(StringComparer.Ordinal)];
    }
}
