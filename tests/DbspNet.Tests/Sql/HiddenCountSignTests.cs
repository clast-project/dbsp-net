// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Sql;

/// <summary>
/// IN, NOT IN and EXISTS join a hidden count of the subquery's rows to the outer rows and compare it with
/// 0. They join its sign (<c>Resolver.SignOfCount</c>): with the count itself, one more subquery row
/// retracted and re-inserted every outer row (docs/design-structural-parallel.md §9.6). The nullable forms
/// join a status made from two counts instead (<see cref="SubqueryStatusTests"/>), for the same reason.
/// </summary>
public class HiddenCountSignTests
{
    internal const int OuterRows = 400;

    internal static readonly string[] Tables =
    [
        "CREATE TABLE o (id INT NOT NULL, k INT, g INT NOT NULL, n INT NOT NULL)",
        "CREATE TABLE i (k INT, g INT NOT NULL, n INT NOT NULL)",
    ];

    private static readonly HashSet<string> Output = ["v"];

    public static TheoryData<string> Queries =>
    [
        "SELECT id FROM o WHERE k NOT IN (SELECT i.k FROM i)",
        "SELECT id FROM o WHERE k NOT IN (SELECT i.k FROM i WHERE i.g = o.g)",
        "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM i)",
        "SELECT id FROM o WHERE NOT EXISTS (SELECT 1 FROM i)",
        "SELECT id, EXISTS (SELECT 1 FROM i) AS e FROM o",
        "SELECT id, EXISTS (SELECT 1 FROM i WHERE i.g = o.g) AS e FROM o",
        "SELECT id, k IN (SELECT i.k FROM i) AS e FROM o",
        "SELECT id, k NOT IN (SELECT i.k FROM i WHERE i.g = o.g) AS e FROM o",
        "SELECT id, n IN (SELECT i.n FROM i) AS e FROM o",
        "SELECT id FROM o WHERE id < 5 OR k IN (SELECT i.k FROM i)",
    ];

    // Two groups; one outer row in 50 has a NULL k. n is 1 for all, so every outer row reads one match count.
    internal static List<(object?[] Values, long Weight)> Outer() =>
        [.. Enumerable.Range(0, OuterRows).Select(x => (new object?[] { x, x % 50 == 0 ? null : x, x % 2, 1 }, 1L))];

    internal static string Rows(ZSet<StructuralRow, Z64> z) => string.Join(
        ";",
        z.Select(e => string.Join(",", Enumerable.Range(0, e.Key.Count).Select(c => Convert.ToString(e.Key[c] ?? "NULL", CultureInfo.InvariantCulture)))
            + "x" + e.Value.Value).Order(StringComparer.Ordinal));

    internal static long LargestDelta(IEnumerable<RootCircuit> circuits) =>
        circuits.Max(c => c.CollectStats().Max(s => s.LastOutputRows));

    /// <summary>A count that moves between non-zero values re-emits no outer row.</summary>
    [Theory]
    [MemberData(nameof(Queries))]
    public void ACountThatStaysNonZero_ReEmitsNoOuterRows(string query)
    {
        // Apart from the join, the filter lets the stats see every outer row the join emits.
        ScalarFilterFoldMode.Enabled = false;
        try
        {
            ReEmitsNoOuterRows(query);
        }
        finally
        {
            ScalarFilterFoldMode.Enabled = true;
        }
    }

    private static void ReEmitsNoOuterRows(string query)
    {
        string[] program = [.. Tables, "CREATE VIEW v AS " + query];
        List<(object?[], long)> loaded =
            [([1, 0, 1], 1), ([1, 0, 1], 1), ([1, 1, 1], 1), ([null, 0, 1], 1), ([null, 0, 1], 1), ([null, 1, 1], 1)];

        // One more row, and one more NULL, in a group that has both.
        List<(object?[], long)> more = [([1, 0, 1], 1), ([null, 0, 1], 1)];

        var serial = SqlProgram.Compile(program, Output);
        serial.Table("o").Push(Outer());
        serial.Table("i").Push(loaded);
        serial.Step();
        Assert.True(LargestDelta([serial.Circuit]) >= OuterRows, "the stats must see the outer rows go by");
        serial.Table("i").Push(more);
        serial.Step();
        Assert.InRange(LargestDelta([serial.Circuit]), 0, 8);

        Assert.True(SqlProgram.TryCompileParallel(program, Output, 2, out var parallel));
        using (parallel)
        {
            parallel!.Table("o").Push(Outer());
            parallel.Table("i").Push(loaded);
            parallel.Step();
            parallel.Table("i").Push(more);
            parallel.Step();
            Assert.InRange(LargestDelta(parallel.Circuit.Replicas), 0, 8);
            Assert.Equal(Rows(serial.Outputs["v"].CurrentView), Rows(parallel.Outputs["v"].CurrentView));
        }
    }

    /// <summary>Counts that reach and leave zero, the NULL count too, change the result as they must: the
    /// view equals the batch evaluation after every tick, serial and parallel.</summary>
    [Theory]
    [MemberData(nameof(Queries))]
    public void CountsCrossingZero_MatchTheBatchResult(string query)
    {
        (object?[], long)[][] ticks =
        [
            [([1, 0, 1], 1)],
            [([1, 0, 1], 1), ([3, 1, 2], 1)],
            [([null, 0, 2], 1)],
            [([null, 0, 2], 1), ([1, 0, 1], -1)],
            [([null, 0, 2], -2)],
            [([1, 0, 1], -1)],
            [([3, 1, 2], -1)],
            [([null, 1, 1], 1)],
            [([null, 1, 1], -1)],
        ];
        CheckAgainstBatch(query, ticks);
    }

    /// <summary>
    /// Under signed inputs a count can be negative, where <c>&gt; 0</c> and <c>= 0</c> are both false. The
    /// sign keeps both answers; a 0 / 1 flag would call a count of -1 an existing row.
    /// </summary>
    [Fact]
    public void ANegativeCount_IsNeitherZeroNorPositive()
    {
        SignedInputsMode.Enabled = true;
        try
        {
            (object?[], long)[] minusOne = [([7, 0, 1], -1)];
            Assert.Equal(string.Empty, View("SELECT id FROM o WHERE id < 2 AND EXISTS (SELECT 1 FROM i)", minusOne));
            Assert.Equal("0,Falsex1;1,Falsex1", View("SELECT id, EXISTS (SELECT 1 FROM i WHERE i.g = 0) AS e FROM o WHERE id < 2", minusOne));

            // The subquery is not empty, so the NULL probe (id 0) drops.
            Assert.Equal("1x1", View("SELECT id FROM o WHERE id < 2 AND k NOT IN (SELECT i.k FROM i)", minusOne));
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    private static string View(string query, (object?[], long)[] inner)
    {
        var p = SqlProgram.Compile([.. Tables, "CREATE VIEW v AS " + query], Output);
        p.Table("o").Push(Outer());
        p.Table("i").Push(inner);
        p.Step();
        return Rows(p.Outputs["v"].CurrentView);
    }

    private static void CheckAgainstBatch(string query, (object?[], long)[][] ticks)
    {
        string[] program = [.. Tables, "CREATE VIEW v AS " + query];
        var plan = SqlProgram.Resolve(program, Output);
        var serial = SqlProgram.Compile(program, Output);
        Assert.True(SqlProgram.TryCompileParallel(program, Output, 2, out var parallel));
        using (parallel)
        {
            serial.Table("o").Push(Outer());
            parallel!.Table("o").Push(Outer());
            var inner = new List<(object?[] Values, long Weight)>();
            foreach (var tick in ticks)
            {
                inner.AddRange(tick);
                serial.Table("i").Push(tick);
                parallel.Table("i").Push(tick);
                serial.Step();
                parallel.Step();

                var batch = Rows(BatchPlanEvaluator.Evaluate(plan.Views[0].Query, Context(plan, inner)));
                Assert.Equal(batch, Rows(serial.Outputs["v"].CurrentView));
                Assert.Equal(batch, Rows(parallel.Outputs["v"].CurrentView));
            }
        }
    }

    internal static BatchEvalContext Context(ResolvedProgram plan, List<(object?[] Values, long Weight)> inner)
    {
        var tables = new Dictionary<string, ZSet<StructuralRow, Z64>>(StringComparer.Ordinal);
        foreach (var t in plan.Tables)
        {
            var b = new ZSetBuilder<StructuralRow, Z64>();
            foreach (var (values, weight) in t.TableName == "o" ? Outer() : inner)
            {
                b.Add(new StructuralRow(BoundaryEncoder.Encode(t.Schema, values)), new Z64(weight));
            }

            tables[t.TableName] = b.Build();
        }

        return new BatchEvalContext(tables, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>());
    }
}
