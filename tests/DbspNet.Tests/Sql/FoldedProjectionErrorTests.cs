// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Sql.Compiler;

namespace DbspNet.Tests.Sql;

/// <summary>
/// A projection folded into a LEFT join (docs/design-bounded-memory.md §5.47) runs on every pair the join's terms
/// form. A left row deleted in the tick that inserts a right row pairs with it at +1 and at -1: the view never holds
/// that pair, so an error it raises must not fail the step. An error of a row the view does hold must.
/// </summary>
public class FoldedProjectionErrorTests
{
    // 12 / (o.amt + i.id - 4) raises for amt = 2 with id = 2, and for amt = 3 with id = 1.
    private const string Value = "12 / (o.amt + i.id - 4) AS x";

    private static readonly Dictionary<string, string> Queries = new(StringComparer.Ordinal)
    {
        ["left"] = $"SELECT o.id, {Value} FROM o LEFT JOIN i ON o.k = i.k",
        ["right"] = $"SELECT o.id, {Value} FROM i RIGHT JOIN o ON o.k = i.k",
        ["residual"] = $"SELECT o.id, {Value} FROM o LEFT JOIN i ON o.k = i.k AND i.id > o.lo",
        ["pad"] = "SELECT o.id, 12 / (o.amt + COALESCE(i.id, 2) - 4) AS x FROM o LEFT JOIN i ON o.k = i.k",
        ["star"] = $"SELECT o.id, {Value}, d.w FROM o LEFT JOIN i ON o.k = i.k LEFT JOIN d ON o.k = d.k",
        ["star_pad"] = "SELECT o.id, 12 / (o.amt + COALESCE(i.id, 2) - 4) AS x, d.w FROM o LEFT JOIN i ON o.k = i.k LEFT JOIN d ON o.k = d.k",
        ["star_middle"] = $"SELECT y.id, y.x, d.w FROM (SELECT o.id, o.k, {Value} FROM o LEFT JOIN i ON o.k = i.k) y LEFT JOIN d ON y.k = d.k",
        ["star_residual"] = $"SELECT o.id, i.id AS x, d.w FROM o LEFT JOIN i ON o.k = i.k AND 12 / (o.amt + i.id - 4) <> 0 LEFT JOIN d ON o.k = d.k",
        ["residual_raises"] = "SELECT o.id, i.id AS x FROM o LEFT JOIN i ON o.k = i.k AND 12 / (o.amt + i.id - 4) <> 0",
    };

    public static TheoryData<string, int, bool> Cases()
    {
        var data = new TheoryData<string, int, bool>();
        foreach (var query in Queries.Keys)
        {
            foreach (var workers in new[] { 0, 3 })
            {
                data.Add(query, workers, false);
                data.Add(query, workers, true);
            }
        }

        return data;
    }

    private sealed class Run : IDisposable
    {
        private readonly CompiledProgram? _serial;
        private readonly ParallelCompiledProgram? _parallel;

        public Run(string query, int workers, CompileOptions options)
        {
            string[] sql =
            [
                "CREATE TABLE o (id BIGINT NOT NULL, k BIGINT, amt BIGINT, lo BIGINT)",
                "CREATE TABLE i (id BIGINT NOT NULL, k BIGINT)",
                "CREATE TABLE d (k BIGINT, w BIGINT)",
                "CREATE VIEW v AS " + Queries[query],
            ];
            var views = new HashSet<string>(["v"], StringComparer.Ordinal);
            if (workers == 0)
            {
                _serial = SqlProgram.Compile(sql, views, null, options);
            }
            else
            {
                Assert.True(SqlProgram.TryCompileParallel(sql, views, workers, out _parallel, null, options));
            }
        }

        public void Push(string table, long weight, params object?[] row)
        {
            if (_serial is not null)
            {
                _serial.Table(table).Push([(row, weight)]);
            }
            else
            {
                _parallel!.Table(table).Push([(row, weight)]);
            }
        }

        public List<string> Step()
        {
            if (_serial is not null)
            {
                _serial.Step();
                return Show(_serial.Outputs["v"].CurrentView);
            }

            _parallel!.Step();
            return Show(_parallel.Outputs["v"].CurrentView);
        }

        private static List<string> Show(ZSet<StructuralRow, DbspNet.Core.Algebra.Z64> view) =>
            [.. view.Select(e => $"{e.Key[0]}:{e.Key[1] ?? "NULL"}*{e.Value.Value}").Order(StringComparer.Ordinal)];

        public void Dispose() => _parallel?.Dispose();
    }

    private static Run Build(string query, int workers, bool blocks, bool spine = false)
    {
        using var mode = TraceBlocksMode.Use(join: blocks);
        return new Run(query, workers, new CompileOptions
        {
            BroadcastSmallDimensionJoins = query.StartsWith("star", StringComparison.Ordinal),
            TraceFamily = spine ? TraceFamily.Spine : TraceFamily.Flat,
        });
    }

    private static void Deleted(Run run, string query)
    {
        run.Push("o", 1, 1L, 1L, 2L, 0L);
        run.Push("o", 1, 2L, 1L, 6L, 0L);
        run.Push("i", 1, 1L, 1L);
        var residual = query is "star_residual" or "residual_raises";
        Assert.Equal(residual ? ["1:1*1", "2:1*1"] : ["1:-12*1", "2:4*1"], run.Step());

        // The row that would raise with the new right row goes in the same tick.
        run.Push("o", -1, 1L, 1L, 2L, 0L);
        run.Push("i", query.EndsWith("pad", StringComparison.Ordinal) ? -1 : 1, query.EndsWith("pad", StringComparison.Ordinal) ? 1L : 2L, 1L);
        Assert.Equal(residual ? ["2:1*1", "2:2*1"] : query.EndsWith("pad", StringComparison.Ordinal) ? ["2:3*1"] : ["2:3*1", "2:4*1"], run.Step());
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void ADeletedRow_RaisesNothing(string query, int workers, bool blocks)
    {
        using var run = Build(query, workers, blocks);
        Deleted(run, query);
    }

    [Theory]
    [InlineData("left")]
    [InlineData("pad")]
    public void ADeletedRow_RaisesNothing_Spine(string query)
    {
        using var run = Build(query, 0, blocks: false, spine: true);
        Deleted(run, query);
    }

    /// <summary>A row the view would hold still fails the step, whether the left or the right side brings it.</summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public void ARowInTheView_StillRaises(string query, int workers, bool blocks)
    {
        foreach (var leftBrings in new[] { true, false })
        {
            using var run = Build(query, workers, blocks);
            run.Push("o", 1, 1L, 1L, 2L, 0L);
            run.Push("i", 1, 1L, 1L);
            run.Step();
            if (leftBrings)
            {
                run.Push("o", 1, 3L, 1L, 3L, 0L);
            }
            else if (query.EndsWith("pad", StringComparison.Ordinal))
            {
                run.Push("i", -1, 1L, 1L);
            }
            else
            {
                run.Push("i", 1, 2L, 1L);
            }

            var error = Assert.ThrowsAny<Exception>(() => run.Step());
            Assert.Contains(nameof(DivideByZeroException), error.ToString(), StringComparison.Ordinal);
        }
    }
}
