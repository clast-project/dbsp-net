// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Reflection;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

/// <summary>
/// The optimizer narrows an aggregate's input to the columns it reads, and rebuilt each
/// <see cref="AggregateCall"/> from its kind, argument and type alone. A percentile lost its
/// fraction and its DISC flag, so every program (and every optimized query) with MEDIAN,
/// APPROX_PERCENTILE, PERCENTILE_CONT or PERCENTILE_DISC over a table with a column the query
/// does not read failed to compile ("Nullable object must have a value").
/// </summary>
public class PercentileNarrowingTests
{
    // No query reads s, so the optimizer always narrows the aggregate's input.
    private static readonly string[] Ddl =
        ["CREATE TABLE t (k INT NOT NULL, v DOUBLE NOT NULL, s VARCHAR, ts TIMESTAMP NOT NULL)"];

    private static readonly SqlType Double = new SqlDoubleType(false);

    /// <summary>Where a query runs: the serial query paths, the parallel queries and the programs.</summary>
    public enum StepPath
    {
        TypedLinear,
        TypedTrace,
        Structural,
        ParallelTyped,
        ParallelStructural,
        Program,
        ParallelProgram,
    }

    private static readonly string[] Queries =
    [
        "SELECT MEDIAN(v) AS m FROM t",
        "SELECT k, APPROX_PERCENTILE(v, 0.9) AS p, COUNT(*) AS c FROM t GROUP BY k",
        "SELECT MEDIAN(v) FILTER (WHERE k > 1) AS m, PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY v) AS p FROM t",
        // The exact temporal path reads the DISC flag: DISC gives a value of the column, CONT
        // interpolates between two.
        "SELECT PERCENTILE_DISC(0.75) WITHIN GROUP (ORDER BY ts) AS d, " +
        "PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY ts) AS c FROM t",
        "SELECT k, MEDIAN(ts) AS m FROM t GROUP BY k",
    ];

    public static TheoryData<StepPath, int> Cases()
    {
        var data = new TheoryData<StepPath, int>();
        for (var q = 0; q < Queries.Length; q++)
        {
            foreach (var path in Enum.GetValues<StepPath>())
            {
                data.Add(path, q);
            }
        }

        return data;
    }

    /// <summary>Optimized, a percentile query gives the rows of the plan as written, step by step
    /// as rows come and go, on every path. (A program is always optimized: it is compared with the
    /// structural query as written.)</summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public void APercentile_OverANarrowedInput_KeepsItsFraction_OnEveryPath(StepPath path, int query)
    {
        var sql = Queries[query];
        using var actual = Open(sql, path, optimize: true);
        using var expected = Open(sql, path is StepPath.Program or StepPath.ParallelProgram ? StepPath.Structural : path, optimize: false);
        object?[][][] steps =
        [
            [[1, 1.0, "a", Ts(1)], [1, 2.0, "b", Ts(2)], [2, 3.0, "a", Ts(3)], [2, 10.0, null, Ts(7)], [2, 4.5, "c", Ts(11)]],
            [[1, 8.0, "a", Ts(5)], [3, 6.0, "d", Ts(4)]],
        ];
        object?[][] deletes = [[2, 10.0, null, Ts(7)], [1, 1.0, "a", Ts(1)]];

        foreach (var step in steps)
        {
            actual.Push(step, 1);
            expected.Push(step, 1);
            actual.Step();
            expected.Step();
            Assert.NotEmpty(expected.View);
            Assert.Equal(expected.View, actual.View);
        }

        actual.Push(deletes, -1);
        expected.Push(deletes, -1);
        actual.Step();
        expected.Step();
        Assert.Equal(expected.View, actual.View);
    }

    /// <summary>The narrowing keeps every field of a call but the argument it remaps. Each field
    /// of <see cref="AggregateCall"/> gets a value other than its default here, so a field added
    /// later that a rewrite drops fails this test (and one with no value here fails it too).</summary>
    [Fact]
    public void Narrowing_KeepsEveryFieldOfTheCall()
    {
        var ctor = typeof(AggregateCall).GetConstructors().Single(); // the primary one
        var call = (AggregateCall)ctor.Invoke(ctor.GetParameters().Select(NonDefault).ToArray());
        var scan = new ScanPlan("t", new Schema([new SchemaColumn("k", Double), new SchemaColumn("v", Double)]));
        var aggregate = new AggregatePlan(
            scan, [], [call], new Schema([new SchemaColumn("p", call.ResultType)]));

        var narrowed = Assert.IsType<AggregatePlan>(PlanOptimizer.Optimize(aggregate));

        Assert.IsType<ProjectPlan>(narrowed.Input);
        Assert.Equal(call with { Argument = new ResolvedColumn(0, Double) }, Assert.Single(narrowed.Aggregates));
    }

    private static object? NonDefault(ParameterInfo p) => p.ParameterType switch
    {
        var t when t == typeof(AggregateKind) => AggregateKind.ApproxPercentile,
        var t when t == typeof(ResolvedExpression) => new ResolvedColumn(1, Double),
        var t when t == typeof(SqlType) => Double.WithNullable(true),
        var t when t == typeof(double?) => 0.3,
        var t when t == typeof(bool) => true,
        _ => throw new InvalidOperationException(
            $"give AggregateCall.{p.Name} a value other than its default in NonDefault"),
    };

    private static Timestamp Ts(long seconds) => new(seconds * 1_000_000L);

    private static LogicalPlan Plan(string query)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var s in Ddl)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        return ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
    }

    private static Run Open(string query, StepPath path, bool optimize)
    {
        var plan = optimize ? PlanOptimizer.Optimize(Plan(query)) : Plan(query);
        switch (path)
        {
            case StepPath.TypedLinear or StepPath.TypedTrace or StepPath.Structural:
                {
                    var prior = LinearAggregateMode.Enabled;
                    LinearAggregateMode.Enabled = path == StepPath.TypedLinear;
                    try
                    {
                        var q = path == StepPath.Structural
                            ? PlanToCircuit.Compile(plan, EmittedEqualityCodec.Instance)
                            : PlanToCircuit.Compile(plan);
                        return new Run(
                            (row, w) => (w > 0 ? (Action<object?[]>)q.Table("t").Insert : q.Table("t").Delete)(row),
                            q.Step,
                            () => q.Current.Select(e => (e.Key.ToArray(), e.Value.Value)),
                            Delta: true,
                            Owner: null);
                    }
                    finally
                    {
                        LinearAggregateMode.Enabled = prior;
                    }
                }

            case StepPath.ParallelTyped:
                {
                    Assert.True(TypedPlanCompiler.TryCompileParallel(plan, 2, out var compiled));
                    var q = compiled!;
                    return new Run(
                        (row, w) => (w > 0 ? (Action<object?[]>)q.Table("t").Insert : q.Table("t").Delete)(row),
                        q.Step,
                        () => q.Current.Select(e => (e.Values, e.Weight)),
                        Delta: true,
                        Owner: q);
                }

            case StepPath.ParallelStructural:
                {
                    Assert.True(PlanToCircuit.TryCompileParallel(plan, 2, out var compiled));
                    var q = compiled!;
                    return new Run(
                        (row, w) => (w > 0 ? (Action<object?[]>)q.Table("t").Insert : q.Table("t").Delete)(row),
                        q.Step,
                        () => q.Current.Select(e => (e.Key.ToArray(), e.Value.Value)),
                        Delta: true,
                        Owner: q);
                }

            case StepPath.Program:
                {
                    var p = SqlProgram.Compile([.. Ddl, "CREATE VIEW v AS " + query], new HashSet<string>(StringComparer.Ordinal) { "v" });
                    return new Run(
                        (row, w) => (w > 0 ? (Action<object?[]>)p.Table("t").Insert : p.Table("t").Delete)(row),
                        p.Step,
                        () => p.Outputs["v"].CurrentView.Select(e => (e.Key.ToArray(), e.Value.Value)),
                        Delta: false,
                        Owner: null);
                }

            default:
                {
                    Assert.True(SqlProgram.TryCompileParallel(
                        [.. Ddl, "CREATE VIEW v AS " + query], new HashSet<string>(StringComparer.Ordinal) { "v" }, 2, out var compiled));
                    var p = compiled!;
                    return new Run(
                        (row, w) => (w > 0 ? (Action<object?[]>)p.Table("t").Insert : p.Table("t").Delete)(row),
                        p.Step,
                        () => p.Outputs["v"].CurrentView.Select(e => (e.Key.ToArray(), e.Value.Value)),
                        Delta: false,
                        Owner: p);
                }
        }
    }

    /// <summary>A compiled query or program, its view kept as sorted text lines: a delta path's
    /// deltas are summed here, a program's view is read as it stands.</summary>
    private sealed record Run(
        Action<object?[], long> Change,
        Action StepCircuit,
        Func<IEnumerable<(object?[] Values, long Weight)>> Read,
        bool Delta,
        IDisposable? Owner) : IDisposable
    {
        private readonly Dictionary<string, long> _view = new(StringComparer.Ordinal);

        public IReadOnlyList<string> View { get; private set; } = [];

        public void Push(object?[][] rows, long weight)
        {
            foreach (var row in rows)
            {
                Change(row, weight);
            }
        }

        public void Step()
        {
            StepCircuit();
            if (!Delta)
            {
                _view.Clear();
            }

            foreach (var (values, weight) in Read())
            {
                var line = string.Join("|", values.Select(v => Convert.ToString(v, CultureInfo.InvariantCulture) ?? "NULL"));
                _view[line] = _view.GetValueOrDefault(line) + weight;
            }

            View = [.. _view.Where(e => e.Value != 0).Select(e => e.Key + " x" + e.Value).Order(StringComparer.Ordinal)];
        }

        public void Dispose() => Owner?.Dispose();
    }
}
