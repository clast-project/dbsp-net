// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Numerics;
using System.Reflection;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Tests.Persistence;

namespace DbspNet.Tests.Sql;

/// <summary>
/// #209: SUM, AVG and STDDEV of a DOUBLE are those of the rows that are left, once a NaN, an infinity or values
/// whose sum passed the DOUBLE range are deleted. On every operator that keeps such a sum, over random steps,
/// with a checkpoint and restore on the way, against sums computed here from the live rows.
/// </summary>
public sealed class NonFiniteAggregateTests : IDisposable
{
    private const string Linear = "SUM(d) AS s, AVG(d) AS a";
    private const string NotLinear = "SUM(d) AS s, AVG(d) AS a, STDDEV_POP(d) AS p";

    // MIN keeps the typed operator trace-backed, with the typed SUM and AVG.
    private const string WithMin = "SUM(d) AS s, AVG(d) AS a, MIN(id) AS m";

    // The finite ones are at least 2^800: a smaller one (1e200) is an ordinary value, beside which a double
    // total loses small rows, as it always has.
    private static readonly double[] Special =
        [double.NaN, double.PositiveInfinity, double.NegativeInfinity, 1e308, 1.1e308, -1e308, -1.7e308, 1e250];

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dbspnet-nonfinite-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_dir))
        {
            TestDirectory.Delete(_dir);
        }
    }

    public static TheoryData<string, string, bool, string> Cases()
    {
        var data = new TheoryData<string, string, bool, string>();
        foreach (var nullable in new[] { false, true })
        {
            data.Add("program", NotLinear, nullable, "IncrementalAggregateOp");
            data.Add("program-blocks", NotLinear, nullable, "IncrementalAggregateOp");
            data.Add("program-managed", NotLinear, nullable, "IncrementalAggregateOp");
            data.Add("program-typed", Linear, nullable, "LinearAggregateOp");
            data.Add("query", Linear, nullable, "LinearAggregateOp");
            data.Add("query", WithMin, nullable, "IncrementalAggregateOp");
            data.Add("query", NotLinear, nullable, "IncrementalAggregateOp");
            data.Add("query-spine", Linear, nullable, "SpineIncrementalAggregateOp");
            data.Add("query-spine", NotLinear, nullable, "SpineIncrementalAggregateOp");
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task Aggregates_AreThoseOfTheRowsLeft(string path, string aggregates, bool nullable, string op)
    {
        for (var seed = 0; seed < 6; seed++)
        {
            var random = new Random(seed);
            var engine = new Engine(path, aggregates, nullable);
            Assert.Contains(op, engine.Circuit.Operators.Select(o => o.GetType().Name.Split('`')[0]));

            if (aggregates == NotLinear && path.StartsWith("program", StringComparison.Ordinal))
            {
                // Blocked is the default; the two traces rebuild a group's state on different paths.
                Assert.Equal(path != "program-managed", engine.IsBlocked);
            }

            var live = new List<object?[]>();
            var id = 0;
            for (var tick = 0; tick < 40; tick++)
            {
                // Groups grow past IncrementalAggregateOp.SmallGroup, whose smaller ones are always refolded.
                for (var n = random.Next(tick < 6 ? 12 : 4); n > 0; n--)
                {
                    double? d = random.Next(5) == 0 ? Special[random.Next(Special.Length)] : random.Next(-50, 50);
                    object?[] row = [random.Next(2), id++, nullable && random.Next(6) == 0 ? null : d];
                    live.Add(row);
                    engine.Table.Insert(row);
                }

                // The special values leave sooner, so groups are often finite again.
                foreach (var row in live.Where(r => random.Next(r[2] is double v && Math.Abs(v) < 1e100 ? 15 : 3) == 0).ToList())
                {
                    live.Remove(row);
                    engine.Table.Delete(row);
                }

                engine.Step();
                Assert.Equal(Expected(live, aggregates), engine.View);

                if (tick % 13 == 12)
                {
                    var dir = Path.Combine(_dir, $"{seed}-{tick}");
                    await Snapshot.WriteAsync(engine.Circuit, dir);
                    var restored = new Engine(path, aggregates, nullable, engine);
                    await Snapshot.ReadAsync(restored.Circuit, dir);
                    engine = restored;
                }
            }
        }
    }

    /// <summary>The issue's own steps: 1 to 8, a NaN, its deletion, and a 5.</summary>
    [Theory]
    [InlineData("program")]
    [InlineData("program-managed")]
    [InlineData("query")]
    public void DeletedNaN_IsGone(string path)
    {
        var engine = new Engine(path, Linear, nullable: true);
        for (var i = 1; i <= 8; i++)
        {
            engine.Table.Insert(0, i, (double)i);
        }

        engine.Step();
        engine.Table.Insert(0, 9, double.NaN);
        engine.Step();
        Assert.Equal(["0|NaN|NaN#1"], engine.View);
        engine.Table.Delete(0, 9, double.NaN);
        engine.Step();
        Assert.Equal(["0|36|4.5#1"], engine.View);
        engine.Table.Insert(0, 10, 5.0);
        engine.Step();
        Assert.Equal([$"0|41|{(41.0 / 9).ToString("R", CultureInfo.InvariantCulture)}#1"], engine.View);
    }

    private static List<string> Expected(List<object?[]> live, string aggregates)
    {
        var rows = new List<string>();
        foreach (var group in live.GroupBy(r => (int)r[0]!))
        {
            var values = group.Where(r => r[2] is not null).Select(r => (double)r[2]!).ToList();
            var cells = new List<object?> { group.Key };
            if (values.Count == 0)
            {
                cells.AddRange([null, null]);
            }
            else
            {
                cells.AddRange([Sum(values), Sum(values) / values.Count]);
            }

            if (aggregates == NotLinear)
            {
                cells.Add(values.Count == 0 ? null : StddevPop(values));
            }
            else if (aggregates == WithMin)
            {
                cells.Add(group.Min(r => (int)r[1]!));
            }

            rows.Add(Text(cells) + "#1");
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    // Every finite value here is a whole number, so a finite sum is exact as a BigInteger, and parsing its
    // digits rounds to nearest (to an infinity past the range). Otherwise IEEE addition, in any order.
    private static double Sum(List<double> values) =>
        values.TrueForAll(double.IsFinite)
            ? double.Parse(
                values.Aggregate(BigInteger.Zero, (a, v) => a + new BigInteger(v)).ToString(CultureInfo.InvariantCulture),
                CultureInfo.InvariantCulture)
            : values.Where(v => !double.IsFinite(v)).Sum();

    private static double StddevPop(List<double> values)
    {
        var sum = Sum(values);
        var squares = Sum(values.ConvertAll(v => v * v));
        var variance = (squares - (sum * sum / values.Count)) / values.Count;
        return Math.Sqrt(variance < 0 ? 0 : variance);
    }

    private static string Text(IEnumerable<object?> cells) => string.Join("|", cells.Select(c => c switch
    {
        null => "NULL",
        double d => (d == 0 ? 0.0 : d).ToString("R", CultureInfo.InvariantCulture),
        _ => Convert.ToString(c, CultureInfo.InvariantCulture),
    }));

    /// <summary>A program or a query compiled one way, and the integral of what it has emitted (a program's own
    /// view; a restored query carries the earlier one's on): an old value not retracted as emitted stays there.</summary>
    private sealed class Engine
    {
        private readonly Action _step;
        private readonly Dictionary<string, long> _view;

        public Engine(string path, string aggregates, bool nullable, Engine? previous = null)
        {
            _view = previous?._view ?? [];
            var ddl = $"CREATE TABLE e (g INT NOT NULL, id INT NOT NULL, d DOUBLE{(nullable ? "" : " NOT NULL")})";
            var select = $"SELECT g, {aggregates} FROM e GROUP BY g";
            if (path.StartsWith("program", StringComparison.Ordinal))
            {
                using var blocks = path switch
                {
                    "program-blocks" => TraceBlocksMode.Use(join: true, freezeEntries: 3, blockEntries: 2),
                    "program-managed" => TraceBlocksMode.Use(join: false),
                    _ => null,
                };
                var program = SqlProgram.Compile(
                    [ddl, "CREATE VIEW v AS " + select],
                    new HashSet<string>(["v"], StringComparer.Ordinal),
                    ArrowSqlSnapshotCodecs.Instance,
                    new CompileOptions { TypeEligibleProgramViews = path == "program-typed" });
                (Circuit, Table) = (program.Circuit, program.Table("e"));
                _step = () =>
                {
                    program.Step();
                    _view.Clear();
                    Integrate(program.Outputs["v"].CurrentView);
                };
                return;
            }

            var resolver = new Resolver(new Catalog());
            resolver.Resolve(Parser.ParseStatement(ddl));
            var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(select))).Query;
            var query = PlanToCircuit.Compile(
                plan,
                ArrowSqlSnapshotCodecs.Instance,
                path == "query-spine" ? new CompileOptions { TraceFamily = TraceFamily.Spine } : null);
            (Circuit, Table) = (query.Circuit, query.Table("e"));
            _step = () =>
            {
                query.Step();
                Integrate(query.Current);
            };
        }

        public RootCircuit Circuit { get; }

        public TableInput Table { get; }

        /// <summary>Whether the aggregate holds its input trace as blocks.</summary>
        public bool IsBlocked
        {
            get
            {
                var op = Circuit.Operators.Single(o => o.GetType().Name.StartsWith("IncrementalAggregateOp", StringComparison.Ordinal));
                return (bool)op.GetType().GetProperty("IsBlocked", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(op)!;
            }
        }

        public List<string> View => [.. _view.Select(e => $"{e.Key}#{e.Value}").Order(StringComparer.Ordinal)];

        public void Step() => _step();

        private void Integrate(ZSet<StructuralRow, DbspNet.Core.Algebra.Z64> delta)
        {
            foreach (var (row, weight) in delta)
            {
                var key = Text(Enumerable.Range(0, row.Count).Select(i => row[i]));
                var total = _view.GetValueOrDefault(key) + weight.Value;
                if (total == 0)
                {
                    _view.Remove(key);
                }
                else
                {
                    _view[key] = total;
                }
            }
        }
    }
}
