// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Persistence;

/// <summary>
/// The pairs of a subquery that no equality links to the outer query, on several workers: where each side of their join is
/// kept, and a snapshot of them restored to another number of workers.
/// </summary>
public class ReshardSubqueryPairsTests
{
    private const string Grid = "grid";
    private const string LeftSmall = "outer values on every worker";
    private const string RightSmall = "subquery's rows on every worker";
    private const string Gathered = "gathered";

    private static readonly string[] Placements = [Grid, LeftSmall, RightSmall, Gathered];

    private static CompileOptions Options(string placement) => placement switch
    {
        Grid => new CompileOptions(),
        Gathered => new CompileOptions { GatherSubqueryPairs = true },
        _ => new CompileOptions
        {
            BroadcastMaxRows = 10,
            RelationRowCounts = new Dictionary<string, long>(StringComparer.Ordinal)
            {
                ["o"] = placement == LeftSmall ? 5 : 1000,
                ["e"] = placement == LeftSmall ? 1000 : 5,
            },
        },
    };

    private static readonly Dictionary<string, string> Queries = new(StringComparer.Ordinal)
    {
        ["count"] = "SELECT y.k, SUM(y.v) AS v, SUM(y.n) AS n FROM (SELECT o.k, o.v, (SELECT COUNT(*) FROM e WHERE e.v < o.v) AS n FROM o) y GROUP BY y.k",
        ["not_exists"] = "SELECT o.k, o.v FROM o WHERE NOT EXISTS (SELECT 1 FROM e WHERE e.v > o.v + 4 AND e.k <> o.k)",
        ["every_pair"] = "SELECT o.k, o.v, (SELECT SUM(e.v * o.v) FROM e) AS s FROM o",
        ["of_groups"] = "SELECT x.k, x.s, (SELECT SUM(e.v) FROM e WHERE e.v < x.s) AS n FROM (SELECT k, SUM(v) AS s FROM o GROUP BY k) x",
        ["nulls"] = "SELECT z.v, COUNT(*) AS c, SUM(z.n) AS n FROM (SELECT w.v, (SELECT COUNT(*) FROM e WHERE w.v IS NULL OR e.v < w.v) AS n "
            + "FROM (SELECT NULLIF(v, 12) AS v FROM o) w) z GROUP BY z.v",
        ["two_levels"] = "SELECT o.k, o.v FROM o WHERE EXISTS (SELECT 1 FROM e WHERE e.v < o.v AND NOT EXISTS (SELECT 1 FROM e AS f WHERE f.v > e.v AND f.v < o.v))",
    };

    private static readonly HashSet<string> Views = new(["v"], StringComparer.Ordinal);

    private static string[] Sql(string query) =>
    [
        "CREATE TABLE o (k INT NOT NULL, v INT NOT NULL)",
        "CREATE TABLE e (k INT NOT NULL, v INT NOT NULL)",
        "CREATE VIEW v AS " + query,
    ];

    private static ParallelCompiledProgram Compile(string query, string placement, int workers)
    {
        Assert.True(SqlProgram.TryCompileParallel(Sql(query), Views, workers, out var p, ArrowSqlSnapshotCodecs.Instance, Options(placement)));
        return p!;
    }

    public static TheoryData<string, string, int, int> Cases()
    {
        var data = new TheoryData<string, string, int, int>();
        foreach (var query in Queries.Keys)
        {
            foreach (var placement in Placements)
            {
                foreach (var (from, to) in new[] { (2, 3), (4, 3), (3, 4), (2, 6), (5, 4), (12, 4), (4, 12) })
                {
                    data.Add(query, placement, from, to);
                }
            }
        }

        return data;
    }

    // Tick 0 fills the tables; a later one adds and takes back rows of both.
    private static IEnumerable<(string Table, object?[] Row, long Weight)> Feed(int tick)
    {
        if (tick == 0)
        {
            for (var i = 0; i < 24; i++)
            {
                yield return ("o", [i % 7, 10 + (i % 9)], 1);
                yield return ("e", [i % 5, 8 + (i % 13)], 1);
            }

            yield break;
        }

        yield return ("o", [tick, 11 + (3 * tick)], 1);
        yield return ("e", [tick % 3, 9 + (4 * tick)], 1);
        yield return ("o", [(tick * 5) % 7, 10 + ((tick * 5) % 9)], -1);
        yield return ("e", [(tick * 6) % 5, 8 + ((tick * 6) % 13)], -1);
    }

    private static string Dump(IEnumerable<KeyValuePair<StructuralRow, Z64>> view, int width) =>
        string.Join("\n", view.Where(e => e.Value.Value != 0)
            .Select(e => string.Join("|", Enumerable.Range(0, width).Select(i => FormattableString.Invariant($"{e.Key[i]}"))) + "#" + e.Value.Value)
            .Order(StringComparer.Ordinal));

    private static void Push(ParallelCompiledProgram p, IEnumerable<(string Table, object?[] Row, long Weight)> rows)
    {
        foreach (var table in rows.GroupBy(r => r.Table))
        {
            p.Table(table.Key).Push([.. table.Select(r => (r.Row, r.Weight))]);
        }

        p.Step();
    }

    /// <summary>The restored program keeps equal to a serial one, over changes that take back rows the snapshot had.</summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public async Task AfterAReshard_EveryStepEqualsTheSerialOne(string query, string placement, int from, int to)
    {
        var fs = new InMemoryTableFileSystem();
        var serial = SqlProgram.Compile(Sql(Queries[query]), Views);
        var width = serial.Outputs["v"].Schema.Count;
        void Serial(int tick)
        {
            foreach (var table in Feed(tick).GroupBy(r => r.Table))
            {
                serial.Table(table.Key).Push([.. table.Select(r => (r.Row, r.Weight))]);
            }

            serial.Step();
        }

        Serial(0);
        using (var producer = Compile(Queries[query], placement, from))
        {
            Push(producer, Feed(0));
            Assert.Equal(Dump(serial.Outputs["v"].CurrentView, width), Dump(producer.Outputs["v"].CurrentView, width));
            await ParallelSnapshot.WriteAsync(producer.Circuit, fs);
        }

        using var restored = Compile(Queries[query], placement, to);
        Assert.Equal(from, await ParallelReshard.RewriteAsync(fs, restored));
        await ParallelSnapshot.ReadAsync(restored.Circuit, fs);
        for (var tick = 1; tick < 5; tick++)
        {
            Serial(tick);
            Push(restored, Feed(tick));
            var expected = Dump(serial.Outputs["v"].CurrentView, width);
            Assert.NotEmpty(expected);
            Assert.Equal(expected, Dump(restored.Outputs["v"].CurrentView, width));
        }
    }

    private static List<WorkerGrid> Grids(ParallelCompiledProgram p, int workers) =>
    [
        .. p.ReshardSpecs.Values
            .Where(s => s.Files.Any(f => f.Placement is ReshardPlacement.OnLine))
            .Select(s =>
            {
                var left = ((ReshardPlacement.OnLine)s.Files.Single(f => f.Name == "left.arrows").Placement).Lines(workers);
                var right = ((ReshardPlacement.OnLine)s.Files.Single(f => f.Name == "right.arrows").Placement).Lines(workers);
                Assert.Equal((true, false, left.Grid), (left.IsRow, right.IsRow, right.Grid));
                return left.Grid;
            }),
    ];

    /// <summary>The shape goes by the sizes known; the operators are the same for every number of workers, as a re-shard
    /// needs them.</summary>
    [Theory]
    [InlineData(Grid, 2, 3)]
    [InlineData(LeftSmall, 1, 6)]
    [InlineData(RightSmall, 6, 1)]
    [InlineData(Gathered, 1, 1)]
    public void ThePlacement_IsTheOneAskedFor(string placement, int rows, int columns)
    {
        foreach (var (name, joins) in new[] { ("count", 1), ("not_exists", 1), ("every_pair", 1), ("of_groups", 1), ("nulls", 1) })
        {
            using var six = Compile(Queries[name], placement, 6);
            Assert.Equal(Enumerable.Repeat(new WorkerGrid(rows, columns), joins), Grids(six, 6));
            foreach (var workers in new[] { 2, 3, 7 })
            {
                using var other = Compile(Queries[name], placement, workers);
                Assert.Equal(Operators(six), Operators(other));
            }
        }
    }

    /// <summary>An ordinary join without a key keeps its place: its pairs are the query's own rows.</summary>
    [Theory]
    [InlineData("SELECT o.k, e.v FROM o, e")]
    [InlineData("SELECT o.k, e.v FROM o JOIN e ON e.v < o.v")]
    [InlineData("SELECT o.k, (SELECT COUNT(*) FROM e WHERE e.k = o.k AND e.v < o.v) AS n FROM o")]
    [InlineData("SELECT o.k, (SELECT COUNT(*) FROM e) AS n FROM o")]
    public void OnlyASubquerysPairs_AreSpread(string query)
    {
        using var p = Compile(query, Grid, 6);
        Assert.Empty(Grids(p, 6));
    }

    /// <summary>With the subquery's rows on every worker the other side is partitioned by its values, so what is counted for
    /// each of them needs no exchange; in a grid it does.</summary>
    [Fact]
    public void WithOneSideOnEveryWorker_TheCountsNeedNoExchange()
    {
        int Exchanges(string placement)
        {
            using var p = Compile(Queries["count"], placement, 4);
            return Operators(p).Count(o => o.Contains("Exchange", StringComparison.Ordinal));
        }

        Assert.Equal(Exchanges(Grid) - 1, Exchanges(RightSmall));
        Assert.Equal(Exchanges(Grid), Exchanges(LeftSmall));
    }

    /// <summary>Only there. Above any other join a projection hides how its rows are partitioned, and the exchange that
    /// could be saved stays: it is in the snapshots of such programs.</summary>
    [Fact]
    public void AboveAnOrdinaryJoin_TheExchangeStays()
    {
        int Exchanges(string query)
        {
            using var p = Compile(query, Grid, 4);
            return Operators(p).Count(o => o.Contains("Exchange", StringComparison.Ordinal));
        }

        const string Join = "SELECT x.k, x.v, e.v AS w FROM (SELECT DISTINCT k, v FROM o) x JOIN e ON e.k = x.k";
        Assert.Equal(Exchanges(Join) + 1, Exchanges($"SELECT j.k, j.v, SUM(j.w) AS s FROM ({Join}) j GROUP BY j.k, j.v"));
    }

    /// <summary>A side whose rows spill within a step (docs/design-bounded-memory.md §5.27) reaches its whole line too.</summary>
    [Theory]
    [InlineData(Grid)]
    [InlineData(LeftSmall)]
    [InlineData(RightSmall)]
    [InlineData(Gathered)]
    public void RowsThatSpillInAStep_ReachTheirWholeLine(string placement)
    {
        using var blocks = TraceBlocksMode.Use(join: true, freezeEntries: 4, blockEntries: 2);
        using var spill = SpillSettings.UseStepSpill(rows: 4, forcedChunk: 4);
        var serial = SqlProgram.Compile(Sql(Queries["count"]), Views);
        using var p = Compile(Queries["count"], placement, 6);
        for (var tick = 0; tick < 4; tick++)
        {
            foreach (var table in Feed(tick).GroupBy(r => r.Table))
            {
                serial.Table(table.Key).Push([.. table.Select(r => (r.Row, r.Weight))]);
            }

            serial.Step();
            Push(p, Feed(tick));
            Assert.Equal(Dump(serial.Outputs["v"].CurrentView, 3), Dump(p.Outputs["v"].CurrentView, 3));
        }
    }

    /// <summary>The typed compiler joins without a key on one worker only, so it leaves these pairs to the other one.</summary>
    [Theory]
    [InlineData(1, true)]
    [InlineData(4, false)]
    public void TheTypedCompiler_LeavesThePairsOfSeveralWorkers(int workers, bool typed)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var ddl in Sql("")[..2])
        {
            resolver.Resolve(Parser.ParseStatement(ddl));
        }

        var query = ((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT o.k, e.v FROM o, e"))).Query;
        var pairs = Assert.IsType<JoinPlan>(Assert.IsType<ProjectPlan>(query).Input);
        foreach (var (spread, expected) in new[] { (false, true), (true, typed) })
        {
            var compiled = TypedPlanCompiler.TryCompileParallel(pairs with { Spread = spread }, workers, out var typedQuery);
            typedQuery?.Dispose();
            Assert.Equal(expected, compiled);
        }
    }

    private static List<string> Operators(ParallelCompiledProgram p) => [.. p.Circuit.Replicas[0].Operators.Select(o => o.GetType().Name)];

    /// <summary>A snapshot whose rows are not where the program says is refused, with nothing committed.</summary>
    [Theory]
    [InlineData(Grid, Gathered, "is stated to live on 1 worker(s), but worker")]
    [InlineData(Gathered, Grid, "does not match where the state actually is")]
    [InlineData(LeftSmall, Grid, "does not match where the state actually is")]
    [InlineData(RightSmall, Grid, "is stated replicated, but worker")]
    [InlineData(Grid, RightSmall, "does not match where the state actually is")]
    public async Task ASnapshotPlacedInAnotherWay_IsRefused(string written, string read, string error)
    {
        var fs = new InMemoryTableFileSystem();
        using (var producer = Compile(Queries["every_pair"], written, 4))
        {
            Push(producer, Feed(0));
            await ParallelSnapshot.WriteAsync(producer.Circuit, fs);
        }

        var pointer = await fs.ReadAllBytesAsync("current.txt");
        // The operators as written: the placement alone is another. (Mostly the operators differ too, and that is refused first.)
        using var other = Compile(Queries["every_pair"], read, 6);
        var placements = other.ReshardSpecs.Values.SelectMany(s => s.Files).Where(f => f.Placement is ReshardPlacement.OnLine).ToDictionary(f => f.Name, f => f.Placement);
        Assert.Equal(["left.arrows", "right.arrows"], placements.Keys.Order(StringComparer.Ordinal));
        using var six = Compile(Queries["every_pair"], written, 6);
        using var restored = new ParallelCompiledProgram(six.Circuit, six.Inputs, six.Outputs, six.ReshardSpecs.ToDictionary(
            kv => kv.Key,
            kv => kv.Value with
            {
                Files = [.. kv.Value.Files.Select(f => f is IndexedReshardFile { Placement: ReshardPlacement.OnLine } side ? side with { Placement = placements[f.Name] } : f)],
            }));
        var ex = await Assert.ThrowsAsync<InvalidDataException>(async () => await ParallelReshard.RewriteAsync(fs, restored));
        Assert.Contains(error, ex.Message, StringComparison.Ordinal);
        Assert.Equal(pointer, await fs.ReadAllBytesAsync("current.txt"));
    }

    /// <summary>
    /// With other options, or other row counts, the same query compiles to the same operators, but they keep the rows on other
    /// workers. The rows a snapshot holds would then miss those to come, so it is refused, by a restore as by a re-shard.
    /// </summary>
    [Theory]
    [InlineData("count", 4)]
    [InlineData("count", 3)]
    [InlineData("not_exists", 4)]
    [InlineData("not_exists", 3)]
    [InlineData("every_pair", 4)]
    [InlineData("every_pair", 3)]
    public async Task ASnapshotOfAProgramWithOtherOptions_IsRefused(string query, int to)
    {
        const int From = 4;
        foreach (var written in Placements)
        {
            var fs = new InMemoryTableFileSystem();
            string expected;
            using (var producer = Compile(Queries[query], written, From))
            {
                Push(producer, Feed(0));
                await ParallelSnapshot.WriteAsync(producer.Circuit, fs);
                Push(producer, Feed(1));
                expected = Dump(producer.Outputs["v"].CurrentView, producer.Outputs["v"].Schema.Count);
            }

            var pointer = await fs.ReadAllBytesAsync("current.txt");
            foreach (var read in Placements.Where(p => p != written).Append(written)) // its own last: a re-shard writes a new one
            {
                using var restored = Compile(Queries[query], read, to);
                async Task Restore()
                {
                    if (to != From)
                    {
                        Assert.Equal(From, await ParallelReshard.RewriteAsync(fs, restored));
                    }

                    await ParallelSnapshot.ReadAsync(restored.Circuit, fs);
                }

                if (read != written)
                {
                    var ex = await Assert.ThrowsAsync<InvalidDataException>(Restore);
                    Assert.Contains("operator fingerprint mismatch", ex.Message, StringComparison.Ordinal);
                    Assert.Equal(pointer, await fs.ReadAllBytesAsync("current.txt"));
                    continue;
                }

                await Restore();
                Push(restored, Feed(1));
                Assert.Equal(expected, Dump(restored.Outputs["v"].CurrentView, restored.Outputs["v"].Schema.Count));
            }
        }
    }

    /// <summary>After a re-shard the delete of a row reaches every worker that keeps a copy of it. Where one stayed, a row
    /// of the other side that comes later would be divided by zero with it.</summary>
    [Theory]
    [InlineData(Grid, true)]
    [InlineData(Grid, false)]
    [InlineData(LeftSmall, true)]
    [InlineData(LeftSmall, false)]
    [InlineData(RightSmall, true)]
    [InlineData(RightSmall, false)]
    [InlineData(Gathered, true)]
    [InlineData(Gathered, false)]
    public async Task ADeletedRow_RaisesNothingAfterAReshard(string placement, bool outer)
    {
        const string Query = "SELECT o.k, o.v, (SELECT COUNT(*) FROM e WHERE 6 / (e.v - o.v) > 1) AS n FROM o";
        var (first, second) = outer ? ("o", "e") : ("e", "o");
        var rows = Enumerable.Range(0, 20).ToList();
        IEnumerable<(string, object?[], long)> Rows(string table, long weight) =>
            rows.Select(n => (table, new object?[] { n, n + 100 }, weight));

        var fs = new InMemoryTableFileSystem();
        using (var producer = Compile(Query, placement, 4))
        {
            Push(producer, Rows(first, 1).Append((second, [1, 1], 1)));
            await ParallelSnapshot.WriteAsync(producer.Circuit, fs);
        }

        using var restored = Compile(Query, placement, 6);
        await ParallelReshard.RewriteAsync(fs, restored);
        await ParallelSnapshot.ReadAsync(restored.Circuit, fs);
        Push(restored, Rows(first, -1));
        Push(restored, Rows(second, 1));
        Assert.Equal(outer ? 0 : 21, restored.Outputs["v"].CurrentView.Count);
        Assert.Throws<DivideByZeroException>(() => Push(restored, Rows(first, 1)));
    }
}
