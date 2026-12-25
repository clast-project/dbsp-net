// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Plan;
using static DbspNet.Tests.Sql.HiddenCountSignTests;

namespace DbspNet.Tests.Sql;

/// <summary>
/// A nullable IN / NOT IN joins one status column (<c>Resolver.LayerSubqueryStatus</c>, issue #164) for
/// whether the subquery has rows and whether it has NULLs. The batch evaluator runs the same rewritten
/// plan, so it cannot catch a wrong status: these tests compute the answer from the subquery's rows.
/// </summary>
public class SubqueryStatusTests
{
    private static readonly string[] Tables =
    [
        "CREATE TABLE o (id INT NOT NULL, k INT, g INT, n INT NOT NULL)",
        "CREATE TABLE i (k INT, g INT, n INT NOT NULL)",
    ];

    private static readonly HashSet<string> Output = ["v"];

    /// <summary>What a query shows of <c>x [NOT] IN (...)</c>.</summary>
    public enum Form
    {
        /// <summary>A NOT IN conjunct of WHERE: an anti-join and a filter on the status.</summary>
        Where,

        /// <summary>The value in the select list.</summary>
        Select,

        /// <summary>The same value under OR in WHERE.</summary>
        Or,
    }

    // query, form, correlated, negated, probe column, value column. The last two pairs have one nullable side.
    public static TheoryData<string, Form, bool, bool, string, string> Queries => new()
    {
        { "SELECT id FROM o WHERE k NOT IN (SELECT i.k FROM i)", Form.Where, false, true, "k", "k" },
        { "SELECT id FROM o WHERE k NOT IN (SELECT i.k FROM i WHERE i.g = o.g)", Form.Where, true, true, "k", "k" },
        { "SELECT id FROM o WHERE k NOT IN (SELECT CAST(i.k AS BIGINT) FROM i WHERE i.g = o.g)", Form.Where, true, true, "k", "k" },
        { "SELECT id FROM o WHERE n NOT IN (SELECT i.k FROM i)", Form.Where, false, true, "n", "k" },
        { "SELECT id FROM o WHERE k NOT IN (SELECT i.n FROM i WHERE i.g = o.g)", Form.Where, true, true, "k", "n" },
        { "SELECT id, k IN (SELECT i.k FROM i) AS e FROM o", Form.Select, false, false, "k", "k" },
        { "SELECT id, k NOT IN (SELECT i.k FROM i) AS e FROM o", Form.Select, false, true, "k", "k" },
        { "SELECT id, k IN (SELECT i.k FROM i WHERE i.g = o.g) AS e FROM o", Form.Select, true, false, "k", "k" },
        { "SELECT id, k NOT IN (SELECT i.k FROM i WHERE i.g = o.g) AS e FROM o", Form.Select, true, true, "k", "k" },
        { "SELECT id, n NOT IN (SELECT i.k FROM i WHERE i.g = o.g) AS e FROM o", Form.Select, true, true, "n", "k" },
        { "SELECT id, k IN (SELECT i.n FROM i) AS e FROM o", Form.Select, false, false, "k", "n" },
        { "SELECT id FROM o WHERE id < 5 OR k IN (SELECT i.k FROM i)", Form.Or, false, false, "k", "k" },
        { "SELECT id FROM o WHERE id < 5 OR k NOT IN (SELECT i.k FROM i WHERE i.g = o.g)", Form.Or, true, true, "k", "k" },
    };

    // Every probe (NULL, 0 to 2) in every group (NULL, 0 to 2). No subquery row is in group 2.
    private static List<(object?[] Values, long Weight)> OuterRows()
    {
        var rows = new List<(object?[], long)>();
        foreach (var g in new int?[] { null, 0, 1, 2 })
        {
            foreach (var k in new int?[] { null, 0, 1, 2 })
            {
                rows.Add(([rows.Count, k, g, k ?? 0], 1));
            }
        }

        return rows;
    }

    /// <summary>The answer from the subquery's rows after every tick, for the serial and the parallel
    /// program.</summary>
    [Theory]
    [MemberData(nameof(Queries))]
    public void MatchesTheAnswerFromTheRows(string query, Form form, bool correlated, bool negated, string probe, string value) =>
        Check(query, form, correlated, negated, probe, value, signed: false);

    /// <summary>
    /// The same under signed inputs, where the row count, the NULL count and the match count can each be
    /// negative, and rows and NULLs can cancel.
    /// </summary>
    [Theory]
    [MemberData(nameof(Queries))]
    public void SignedInputs_MatchTheAnswerFromTheRows(string query, Form form, bool correlated, bool negated, string probe, string value)
    {
        SignedInputsMode.Enabled = true;
        try
        {
            Check(query, form, correlated, negated, probe, value, signed: true);
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    /// <summary>Each scalar join keeps a copy of the outer rows: the status is one, beside the match count
    /// that IN needs outside WHERE.</summary>
    [Theory]
    [MemberData(nameof(Queries))]
    public void JoinsOneStatusColumn(string query, Form form, bool correlated, bool negated, string probe, string value)
    {
        _ = (correlated, negated, probe, value);
        var plan = SqlProgram.Resolve([.. Tables, "CREATE VIEW v AS " + query], Output).Views[0].Query;
        Assert.Equal(form == Form.Where ? 1 : 2, OuterSideJoins(plan));
    }

    /// <summary>
    /// The typed compiler has no semi-join and no correlated scalar join, so it refuses every view here. It
    /// takes the uncorrelated status join and its filter, below NOT IN's anti-join, and agrees with the
    /// structural compiler in each state.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TheUncorrelatedStatusFilter_CompilesTyped(bool signedInputs)
    {
        SignedInputsMode.Enabled = signedInputs;
        try
        {
            var view = SqlProgram.Resolve([.. Tables, "CREATE VIEW v AS SELECT id FROM o WHERE k NOT IN (SELECT i.k FROM i)"], Output).Views[0].Query;
            while (view is not SemiJoinPlan)
            {
                view = ((ProjectPlan)view).Input;
            }

            var filter = PlanOptimizer.Optimize(((SemiJoinPlan)view).Input);
            Assert.True(TypedPlanCompiler.TryCompile(filter, out var typed));
            var structural = PlanToCircuit.Compile(filter);
            List<(object?[], long)>[] ticks =
            [
                [],                                               // no rows
                [([1, 0, 1], 1)],                                 // no NULL
                [([null, 0, 0], 1)],                              // a NULL
                [([1, 0, 1], -1)],                                // only the NULL
                [([null, 0, 0], -1)],                             // no rows again
                [([null, 0, 0], signedInputs ? -1 : 1)],             // a negative NULL count
            ];
            typed!.Table("o").Push(OuterRows());
            structural.Table("o").Push(OuterRows());
            var emitted = 0;
            foreach (var tick in ticks)
            {
                typed.Table("i").Push(tick);
                structural.Table("i").Push(tick);
                typed.Step();
                structural.Step();
                foreach (var (row, weight) in structural.Current)
                {
                    Assert.Equal(weight.Value, typed.WeightOf([.. Enumerable.Range(0, row.Count).Select(c => row[c])]).Value);
                    emitted++;
                }

                Assert.Equal(structural.Current.Count, typed.Current.Count());
            }

            Assert.True(emitted > 0);
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    /// <summary>The status aggregate keeps its input rows and rescans a group it touches, so that input has
    /// at most a row for the NULLs and one for the rest per group, not the subquery's distinct values.</summary>
    [Theory]
    [InlineData("SELECT id FROM o WHERE k NOT IN (SELECT i.k FROM i)", 2)]
    [InlineData("SELECT id FROM o WHERE k NOT IN (SELECT i.k FROM i WHERE i.g = o.g)", 4)]
    public void TheStatusAggregate_KeepsNoValues(string query, int rows)
    {
        var plan = SqlProgram.Resolve([.. Tables, "CREATE VIEW v AS " + query], Output);
        var node = plan.Views[0].Query;
        while (node is not (ScalarSubqueryJoinPlan or CorrelatedScalarSubqueryJoinPlan))
        {
            node = node switch
            {
                ProjectPlan p => p.Input,
                FilterPlan f => f.Input,
                _ => ((SemiJoinPlan)node).Input,
            };
        }

        var status = (ProjectPlan)(node is ScalarSubqueryJoinPlan s ? s.Subqueries[0] : ((CorrelatedScalarSubqueryJoinPlan)node).Subquery);
        var aggregate = Assert.IsType<AggregatePlan>(status.Input);
        var inner = Enumerable.Range(0, 500).Select(x => (new object?[] { x < 10 ? null : x, x % 2, x }, 1L)).ToList();
        Assert.Equal(rows, BatchPlanEvaluator.Evaluate(aggregate.Input, Context(plan, inner)).Count);
    }

    // The scalar joins on the outer rows' path, which is each node's first input.
    private static int OuterSideJoins(LogicalPlan plan) => plan switch
    {
        ScalarSubqueryJoinPlan s => 1 + OuterSideJoins(s.Input),
        CorrelatedScalarSubqueryJoinPlan c => 1 + OuterSideJoins(c.Input),
        SemiJoinPlan s => OuterSideJoins(s.Input),
        FilterPlan f => OuterSideJoins(f.Input),
        ProjectPlan p => OuterSideJoins(p.Input),
        ScanPlan => 0,
        _ => throw new InvalidOperationException("unexpected node " + plan.GetType().Name),
    };

    private static void Check(string query, Form form, bool correlated, bool negated, string probe, string value, bool signed)
    {
        string[] program = [.. Tables, "CREATE VIEW v AS " + query];

        var serial = SqlProgram.Compile(program, Output);
        Assert.True(SqlProgram.TryCompileParallel(program, Output, 2, out var parallel));
        using (parallel)
        {
            serial.Table("o").Push(OuterRows());
            parallel!.Table("o").Push(OuterRows());
            var inner = new Dictionary<(int? K, int? G, int N), long>();
            var rng = new Random(164);
            for (var tick = 0; tick < 150; tick++)
            {
                var delta = new List<(object?[], long)>();
                if (tick % 10 == 9)
                {
                    // Empty the subquery now and then: the walk rarely does.
                    delta.AddRange(inner.Where(r => r.Value != 0).Select(r => (Values(r.Key), -r.Value)));
                    inner.Clear();
                }
                else
                {
                    for (var change = rng.Next(1, 3); change > 0; change--)
                    {
                        int? k = rng.Next(3) == 0 ? null : rng.Next(2);
                        var row = (k, rng.Next(5) == 0 ? null : (int?)rng.Next(2), k ?? 0);
                        var held = inner.GetValueOrDefault(row);
                        long weight = rng.Next(2) == 0 && (signed || held > 0) ? -1 : 1;
                        inner[row] = held + weight;
                        delta.Add((Values(row), weight));
                    }
                }

                serial.Table("i").Push(delta);
                parallel.Table("i").Push(delta);
                serial.Step();
                parallel.Step();

                var expected = Expected(form, correlated, negated, probe, value, inner);
                Assert.Equal(expected, Rows(serial.Outputs["v"].CurrentView));
                Assert.Equal(expected, Rows(parallel.Outputs["v"].CurrentView));
            }
        }

        static object?[] Values((int? K, int? G, int N) row) => [row.K, row.G, row.N];
    }

    private static string Expected(
        Form form, bool correlated, bool negated, string probeColumn, string valueColumn, Dictionary<(int? K, int? G, int N), long> inner)
    {
        var lines = new List<string>();
        foreach (var (values, _) in OuterRows())
        {
            var id = (int)values[0]!;
            var probe = (int?)values[probeColumn == "k" ? 1 : 3];
            var g = (int?)values[2];
            var group = inner.Where(r => !correlated || (g is not null && r.Key.G == g)).ToList();
            int? Value((int? K, int? G, int N) row) => valueColumn == "k" ? row.K : row.N;
            var rows = group.Sum(r => r.Value);
            var nulls = group.Where(r => Value(r.Key) is null).Sum(r => r.Value);
            var matched = probe is not null && group.Where(r => Value(r.Key) == probe).Sum(r => r.Value) > 0;

            if (form == Form.Where)
            {
                if (!matched && (rows == 0 || (probe is not null && nulls == 0)))
                {
                    lines.Add($"{id}x1");
                }

                continue;
            }

            bool? isIn = matched ? true : rows == 0 ? false : probe is null || nulls > 0 ? null : false;
            var answer = negated ? !isIn : isIn;
            if (form == Form.Select)
            {
                lines.Add($"{id},{answer?.ToString() ?? "NULL"}x1");
            }
            else if (id < 5 || answer == true)
            {
                lines.Add($"{id}x1");
            }
        }

        return string.Join(";", lines.Order(StringComparer.Ordinal));
    }
}
