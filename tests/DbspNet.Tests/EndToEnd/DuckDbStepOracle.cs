// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using CsCheck;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Plan;
using DuckDB.NET.Data;

namespace DbspNet.Tests.EndToEnd;

/// <summary>
/// A query over two small tables against DuckDB: after every step of random multiset inserts and deletes, every
/// compile path (the plan as written, typed, structural and spine; the optimized plan; a serial program and a
/// parallel one, which optimize) and the batch oracle equal DuckDB's rows. The values are few and
/// often NULL, so rows match, miss and pad.
/// </summary>
internal static class DuckDbStepOracle
{
    private const string TableA = "CREATE TABLE a (g INT, v INT)";
    private const string TableB = "CREATE TABLE b (g INT, v INT)";

    private enum CompilePath
    {
        Typed,
        Structural,
        Spine,
        Optimized,
        Program,
    }

    /// <summary>A parallel program, named in a failure.</summary>
    internal sealed record OnWorkers(string Name, int Workers, CompileOptions? Options = null);

    /// <param name="name">Names the query in a failure.</param>
    /// <param name="sql">The query, over <c>a</c> and <c>b</c>.</param>
    /// <param name="iterations">How many histories of the tables.</param>
    /// <param name="onWorkers">Whether it runs on several workers too; a recursion does not.</param>
    /// <param name="duckSql">The query as DuckDB is asked it, if in other words.</param>
    /// <param name="parallel">The parallel programs; one on two workers if null.</param>
    public static void EveryStep_EqualsDuckDb(
        string name, string sql, int iterations = 30, bool onWorkers = true, string? duckSql = null, IReadOnlyList<OnWorkers>? parallel = null)
    {
        parallel ??= onWorkers ? [new OnWorkers("ParallelProgram", 2)] : [];
        string[] program = [TableA, TableB, "CREATE VIEW v AS " + sql];
        var plan = SqlProgram.Resolve(program, new HashSet<string>(["v"])).Views.Single(v => v.ViewName == "v").Query;

        // A row: its table, and g and v each NULL (-1) or 0 to 2.
        var genRow = Gen.Select(Gen.Bool, Gen.Int[-1, 2], Gen.Int[-1, 2]);
        var genOp = Gen.Select(genRow, Gen.Int[0, 9], Gen.Int[0, 999]);
        genOp.Array[0, 8].Array[1, 6].Sample(steps =>
        {
            using var duck = new DuckDBConnection("Data Source=:memory:");
            duck.Open();
            Execute(duck, TableA);
            Execute(duck, TableB);
            var engines = Enum.GetValues<CompilePath>().ToDictionary(p => p.ToString(), p => Engine.Of(p, plan, program));
            foreach (var run in parallel)
            {
                engines.Add(run.Name, Engine.Of(run, program));
            }

            try
            {
                var bags = new Dictionary<string, Dictionary<string, (object?[] Row, long Count)>>
                {
                    ["a"] = new(StringComparer.Ordinal),
                    ["b"] = new(StringComparer.Ordinal),
                };
                var history = new List<string>();
                for (var s = 0; s < steps.Length; s++)
                {
                    var deltas = new Dictionary<string, Dictionary<string, (object?[] Row, long Weight)>>
                    {
                        ["a"] = new(StringComparer.Ordinal),
                        ["b"] = new(StringComparer.Ordinal),
                    };
                    foreach (var ((toA, g, v), kind, pick) in steps[s])
                    {
                        var table = toA ? "a" : "b";
                        var bag = bags[table];
                        object?[] row;
                        long weight;
                        if (kind < 6 || bag.Count == 0)
                        {
                            row = kind < 2 && bag.Count > 0 ? bag.Values.ElementAt(pick % bag.Count).Row : [Value(g), Value(v)];
                            weight = 1;
                        }
                        else
                        {
                            var e = bag.Values.ElementAt(pick % bag.Count);
                            row = e.Row;
                            weight = kind == 9 ? -e.Count : -1;
                        }

                        var key = string.Join("|", row.Select(Cell));
                        var count = (bag.TryGetValue(key, out var have) ? have.Count : 0) + weight;
                        if (count == 0)
                        {
                            bag.Remove(key);
                        }
                        else
                        {
                            bag[key] = (row, count);
                        }

                        var delta = deltas[table];
                        delta[key] = (row, (delta.TryGetValue(key, out var d) ? d.Weight : 0) + weight);
                    }

                    history.Add($"step {s}: " + string.Join(", ", deltas.SelectMany(t => t.Value.Where(x => x.Value.Weight != 0).Select(x => $"{t.Key}({x.Key}) {x.Value.Weight:+#;-#}"))));
                    foreach (var engine in engines.Values)
                    {
                        engine.Step(deltas.ToDictionary(
                            t => t.Key, t => t.Value.Values.Where(x => x.Weight != 0).Select(x => (x.Row, x.Weight)).ToList(), StringComparer.Ordinal));
                    }

                    foreach (var (table, bag) in bags)
                    {
                        Execute(duck, "DELETE FROM " + table);
                        foreach (var (row, n) in bag.Values)
                        {
                            for (var i = 0; i < n; i++)
                            {
                                Execute(duck, $"INSERT INTO {table} VALUES (" + string.Join(", ", row.Select(Cell)) + ")");
                            }
                        }
                    }

                    var expected = Query(duck, duckSql ?? sql);
                    var tables = bags.ToDictionary(t => t.Key, t => ZSetOf(t.Value.Values), StringComparer.Ordinal);
                    var batch = Normalize(BatchPlanEvaluator.Evaluate(plan, new BatchEvalContext(tables, [])));
                    Assert.True(
                        Same(batch, expected),
                        $"{name}, batch oracle, step {s}: expected {Show(expected)}, got {Show(batch)}\n  " + string.Join("\n  ", history));
                    foreach (var (path, engine) in engines)
                    {
                        var actual = Normalize(engine.View);
                        Assert.True(
                            Same(actual, expected),
                            $"{name}, {path} path, step {s}: expected {Show(expected)}, got {Show(actual)}\n  " + string.Join("\n  ", history));
                    }
                }
            }
            finally
            {
                foreach (var engine in engines.Values)
                {
                    engine.Dispose();
                }
            }
        }, iter: iterations);
    }

    /// <summary>One compile path: its steps, and its rows so far.</summary>
    private sealed class Engine : IDisposable
    {
        private readonly CompiledQuery? _query;
        private readonly CompiledProgram? _program;
        private readonly ParallelCompiledProgram? _parallel;
        private ZSet<StructuralRow, Z64> _accumulated = ZSet<StructuralRow, Z64>.Empty;

        private Engine(CompiledQuery? query, CompiledProgram? program, ParallelCompiledProgram? parallel)
        {
            _query = query;
            _program = program;
            _parallel = parallel;
        }

        public static Engine Of(OnWorkers run, string[] program)
        {
            Assert.True(SqlProgram.TryCompileParallel(program, new HashSet<string>(["v"]), run.Workers, out var parallel, options: run.Options));
            return new Engine(null, null, parallel);
        }

        public static Engine Of(CompilePath path, LogicalPlan plan, string[] program)
        {
            if (path == CompilePath.Program)
            {
                return new Engine(null, SqlProgram.Compile(program, new HashSet<string>(["v"])), null);
            }

            return new Engine(path switch
            {
                CompilePath.Typed => PlanToCircuit.Compile(plan),
                CompilePath.Structural => PlanToCircuit.Compile(plan, options: new CompileOptions { ShareArrangements = true }),
                CompilePath.Spine => PlanToCircuit.Compile(plan, options: new CompileOptions { TraceFamily = TraceFamily.Spine }),
                _ => PlanToCircuit.Compile(PlanOptimizer.Optimize(plan)),
            }, null, null);
        }

        public ZSet<StructuralRow, Z64> View =>
            _program?.Outputs["v"].CurrentView ?? _parallel?.Outputs["v"].CurrentView ?? _accumulated;

        public void Step(Dictionary<string, List<(object?[] Row, long Weight)>> deltas)
        {
            foreach (var (table, changes) in deltas)
            {
                if (changes.Count == 0)
                {
                    continue;
                }

                if (_query is not null && _query.Inputs.ContainsKey(table))
                {
                    _query.Table(table).Push(changes);
                }
                else if (_program is not null)
                {
                    _program.Inputs[table].Push(changes);
                }
                else
                {
                    _parallel?.Table(table).Push(changes);
                }
            }

            if (_query is not null)
            {
                _query.Step();
                _accumulated += _query.Current;
            }

            _program?.Step();
            _parallel?.Step();
        }

        public void Dispose() => _parallel?.Dispose();
    }

    private static int? Value(int v) => v < 0 ? null : v;

    private static ZSet<StructuralRow, Z64> ZSetOf(IEnumerable<(object?[] Row, long Count)> rows)
    {
        var builder = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (row, count) in rows)
        {
            builder.Add(new StructuralRow(row), new Z64(count));
        }

        return builder.Build();
    }

    private static string Cell(object? v) => v is null ? "NULL" : Convert.ToString(v, CultureInfo.InvariantCulture)!;

    private static Dictionary<string, long> Normalize(ZSet<StructuralRow, Z64> rows)
    {
        var result = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var (row, weight) in rows)
        {
            var key = string.Join("|", Enumerable.Range(0, row.Count).Select(i => Cell(row[i])));
            result[key] = result.GetValueOrDefault(key) + weight.Value;
        }

        foreach (var key in result.Where(kv => kv.Value == 0).Select(kv => kv.Key).ToList())
        {
            result.Remove(key);
        }

        return result;
    }

    private static Dictionary<string, long> Query(DuckDBConnection duck, string sql)
    {
        using var cmd = duck.CreateCommand();
        cmd.CommandText = sql;
        using var reader = cmd.ExecuteReader();
        var rows = new Dictionary<string, long>(StringComparer.Ordinal);
        while (reader.Read())
        {
            var key = string.Join("|", Enumerable.Range(0, reader.FieldCount).Select(i => Cell(reader.IsDBNull(i) ? null : reader.GetValue(i))));
            rows[key] = rows.GetValueOrDefault(key) + 1;
        }

        return rows;
    }

    private static void Execute(DuckDBConnection duck, string sql)
    {
        using var cmd = duck.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private static bool Same(Dictionary<string, long> a, Dictionary<string, long> b) =>
        a.Count == b.Count && a.All(kv => b.TryGetValue(kv.Key, out var w) && w == kv.Value);

    private static string Show(Dictionary<string, long> rows) =>
        "{" + string.Join(", ", rows.OrderBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => kv.Value == 1 ? kv.Key : $"{kv.Key} x{kv.Value}")) + "}";
}
