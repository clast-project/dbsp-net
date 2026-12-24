// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Clast.DatabaseDecimal;
using Clast.DatabaseDecimal.Text;
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

/// <summary>
/// The common type of two DECIMALs has the larger scale and room for the larger integer part, so it
/// holds both: <c>DECIMAL(5,2)</c> and <c>DECIMAL(4,3)</c> compare, join and combine in
/// <c>DECIMAL(6,3)</c>. It was the larger precision with the larger scale, <c>DECIMAL(5,3)</c>,
/// which holds neither 817.74 nor 99.999 beside it, so a step with 817.74 failed.
/// </summary>
public class DecimalCommonTypeTests
{
    private static readonly string[] Ddl = ["CREATE TABLE c (a DECIMAL(5,2) NOT NULL, b DECIMAL(4,3) NOT NULL)"];

    public enum CompilePath
    {
        Typed,
        Structural,
        Program,
    }

    [Theory]
    [InlineData("DECIMAL(5,2)", "DECIMAL(4,3)", 6, 3)]
    [InlineData("DECIMAL(4,3)", "DECIMAL(5,2)", 6, 3)]
    [InlineData("DECIMAL(10,0)", "DECIMAL(3,3)", 13, 3)]
    [InlineData("DECIMAL(7,2)", "DECIMAL(7,2)", 7, 2)]
    [InlineData("DECIMAL(9,4)", "DECIMAL(6,1)", 9, 4)]
    // Past 38 digits no DECIMAL holds both: 38 digits and the larger scale, as before.
    [InlineData("DECIMAL(38,0)", "DECIMAL(38,10)", 38, 10)]
    [InlineData("DECIMAL(30,0)", "DECIMAL(20,15)", 38, 15)]
    // An integer beside a DECIMAL is unchanged: DECIMAL(38, s).
    [InlineData("INT", "DECIMAL(5,2)", 38, 2)]
    [InlineData("DECIMAL(5,2)", "BIGINT", 38, 2)]
    public void TheCommonType_HoldsBoth(string left, string right, int precision, int scale)
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement($"CREATE TABLE t (x {left} NOT NULL, y {right}, f BOOLEAN NOT NULL)"));
        string[] queries =
        [
            "SELECT CASE WHEN f THEN x ELSE y END AS v FROM t",
            "SELECT COALESCE(y, x) AS v FROM t",
            "SELECT x AS v FROM t UNION ALL SELECT y FROM t",
        ];
        foreach (var query in queries)
        {
            var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
            var type = Assert.IsType<SqlDecimalType>(plan.Schema[0].Type);
            Assert.Equal((precision, scale), (type.Precision, type.Scale));
        }
    }

    /// <summary>
    /// 817.74, a DECIMAL(5,2), beside a DECIMAL(4,3): compared, chosen by CASE, in a UNION ALL, an
    /// IN list and a join key. Each step failed with <c>The result does not fit NUMERIC(5,3)</c>.
    /// </summary>
    [Theory]
    [InlineData(CompilePath.Typed)]
    [InlineData(CompilePath.Structural)]
    [InlineData(CompilePath.Program)]
    public void AValueOfEitherSide_Fits(CompilePath path)
    {
        (string Query, object?[][] Rows)[] cases =
        [
            ("SELECT a, a > b AS g, a = b AS e FROM c", [[D("817.74", 2), true, false], [D("1.5", 2), false, true]]),
            ("SELECT CASE WHEN a > 100 THEN a ELSE b END AS v FROM c", [[D("817.74", 3)], [D("1.5", 3)]]),
            ("SELECT a AS v FROM c UNION ALL SELECT b FROM c", [[D("817.74", 3)], [D("1.234", 3)], [D("1.5", 3)], [D("1.5", 3)]]),
            // No integer in the list: it would make the common type DECIMAL(38,3), which holds 817.74 anyway.
            ("SELECT a FROM c WHERE a IN (b, CAST(2 AS DECIMAL(4,3)))", [[D("1.5", 2)]]),
            ("SELECT x.a, y.b FROM c x JOIN c y ON x.a = y.b", [[D("1.5", 2), D("1.5", 3)]]),
        ];

        foreach (var (query, rows) in cases)
        {
            var view = Run(query, path, [["817.74", "1.234"], ["1.5", "1.5"]]);
            foreach (var row in rows)
            {
                Assert.Equal(rows.Count(r => new StructuralRow(r).Equals(new StructuralRow(row))), view.WeightOf(new StructuralRow(row)).Value);
            }

            Assert.Equal(rows.Length, view.Sum(e => e.Value.Value));
        }
    }

    private static Decimal128 D(string text, int scale) =>
        DecimalText.ParseDecimal128(text, DecimalType.Numeric(38, scale));

    private static ZSet<StructuralRow, Z64> Run(string query, CompilePath path, object?[][] rows)
    {
        if (path == CompilePath.Program)
        {
            var program = SqlProgram.Compile([.. Ddl, "CREATE VIEW v AS " + query], new HashSet<string>(StringComparer.Ordinal) { "v" });
            foreach (var row in rows)
            {
                program.Table("c").Insert(row);
            }

            program.Step();
            return program.Outputs["v"].CurrentView;
        }

        var resolver = new Resolver(new Catalog());
        foreach (var s in Ddl)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
        var q = PlanToCircuit.Compile(plan, options: new CompileOptions { ShareArrangements = path == CompilePath.Structural, StoredOutput = true });
        foreach (var row in rows)
        {
            q.Table("c").Insert(row);
        }

        q.Step();
        return q.CurrentView;
    }
}
