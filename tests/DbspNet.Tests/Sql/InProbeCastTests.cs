// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Sql.Compiler;

namespace DbspNet.Tests.Sql;

/// <summary>
/// <c>x IN (SELECT y ...)</c> outside WHERE's top-level AND joins a match count on y cast to the operands'
/// common type. x must be cast to it too: an INT key never equals a BIGINT one, and a state block refuses it.
/// </summary>
public class InProbeCastTests
{
    private static readonly HashSet<string> Output = ["v"];

    /// <summary>Row 1's x equals the subquery's only value, row 2's does not. The views give the columns their
    /// types, so that the probe is a bare column.</summary>
    [Theory]
    [InlineData("INT", "BIGINT")]
    [InlineData("BIGINT", "INT")]
    [InlineData("INT", "DOUBLE")]
    [InlineData("INT", "DECIMAL(10, 2)")]
    [InlineData("DECIMAL(10, 1)", "DECIMAL(10, 3)")]
    [InlineData("DECIMAL(10, 3)", "DECIMAL(10, 1)")]
    public void ProbeOfAnotherType_Matches(string probe, string value)
    {
        foreach (var notNull in new[] { "", " NOT NULL" })
        {
            string[] tables =
            [
                $"CREATE TABLE ot (id INT NOT NULL, g INT NOT NULL, x INT{notNull})",
                $"CREATE TABLE it (g INT NOT NULL, y INT{notNull})",
                $"CREATE VIEW o AS SELECT id, g, CAST(x AS {probe}) AS x FROM ot",
                $"CREATE VIEW i AS SELECT g, CAST(y AS {value}) AS y FROM it",
            ];
            Assert.Equal("1,Truex1;2,Falsex1", View(tables, "SELECT id, x IN (SELECT y FROM i) AS e FROM o"));
            Assert.Equal("1,Falsex1;2,Truex1", View(tables, "SELECT id, x NOT IN (SELECT y FROM i WHERE i.g = o.g) AS e FROM o"));
            Assert.Equal("1x1", View(tables, "SELECT id FROM o WHERE id > 5 OR x IN (SELECT y FROM i)"));
        }
    }

    private static string View(string[] tables, string query)
    {
        List<(object?[], long)> outer = [([1, 0, 1], 1), ([2, 0, 2], 1)];
        List<(object?[], long)> inner = [([0, 1], 1)];
        string[] program = [.. tables, "CREATE VIEW v AS " + query];
        var serial = SqlProgram.Compile(program, Output);
        serial.Table("ot").Push(outer);
        serial.Table("it").Push(inner);
        serial.Step();
        var rows = HiddenCountSignTests.Rows(serial.Outputs["v"].CurrentView);

        Assert.True(SqlProgram.TryCompileParallel(program, Output, 2, out var parallel));
        using (parallel)
        {
            parallel!.Table("ot").Push(outer);
            parallel.Table("it").Push(inner);
            parallel.Step();
            Assert.Equal(rows, HiddenCountSignTests.Rows(parallel.Outputs["v"].CurrentView));
        }

        return rows;
    }
}
