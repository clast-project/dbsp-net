// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Circuit;
using DbspNet.Sql.Compiler;
using Xunit;

namespace DbspNet.Tests.Sql;

/// <summary>
/// The Phase 0 measurement instruments (docs/research-shared-arrangements-delta-joins.md §5): the
/// state footprint walk, the role / relation attribution and join-shape census, and the program
/// path's opt-in intra-view arrangement sharing.
/// </summary>
public class StateAttributionTests
{
    private static readonly string[] StarSql =
    [
        "CREATE TABLE f (id INT NOT NULL, a_id INT NOT NULL, b_id INT NOT NULL, v INT NOT NULL)",
        "CREATE TABLE a (a_id INT NOT NULL, an VARCHAR NOT NULL)",
        "CREATE TABLE b (b_id INT NOT NULL, bn VARCHAR NOT NULL)",
        // A snowflake: f to a on a_id, then to b on b_id — a 3-way inner region with one intermediate.
        "CREATE VIEW v3 AS SELECT f.id, f.v, a.an, b.bn FROM f JOIN a ON f.a_id = a.a_id JOIN b ON f.b_id = b.b_id",
        // A second reader of a by a_id in another view: a cross-view shareable arrangement.
        "CREATE VIEW v2 AS SELECT f.id, a.an FROM f JOIN a ON f.a_id = a.a_id",
    ];

    private static CompiledProgram CompileTagged(string[] sql, ISet<string> views, CompileOptions? options = null)
    {
        var previous = StateAttribution.ForceCapture;
        StateAttribution.ForceCapture = true;
        try
        {
            return SqlProgram.Compile(sql, views, options: options);
        }
        finally
        {
            StateAttribution.ForceCapture = previous;
        }
    }

    private static void LoadStar(CompiledProgram p)
    {
        for (var i = 0; i < 400; i++)
        {
            p.Table("f").Insert(i, i % 20, i % 7, i * 3);
        }

        for (var i = 0; i < 20; i++)
        {
            p.Table("a").Insert(i, "a-" + i);
        }

        for (var i = 0; i < 7; i++)
        {
            p.Table("b").Insert(i, "b-" + i);
        }

        p.Step();
    }

    [Fact]
    public void Footprint_SplitsAJoinsTracesBySide()
    {
        // The footprint is RESIDENT managed bytes (it is checked against the live heap, §5): a run
        // spilled to a file and dropped by the block cache counts its index, not its body. This test
        // is about the split by side, so it keeps the traces resident. Under the forced suites
        // (DBSPNET_SPILL=on, DBSPNET_SPILL_MIN_MIB=0, a 1 MiB process-wide DBSPNET_BLOCK_CACHE_MIB)
        // the left run would spill and be the cache's first victim once earlier tests' blocks fill
        // it, measuring 500 rows of strings smaller than 50 rows of ints.
        using var resident = DbspNet.Core.Operators.Stateful.Blocks.SpillSettings.SuppressSpill();
        var p = SqlProgram.Compile(
        [
            "CREATE TABLE l (k INT NOT NULL, x VARCHAR NOT NULL)",
            "CREATE TABLE r (k INT NOT NULL, y INT NOT NULL)",
            "CREATE VIEW j AS SELECT l.x, r.y FROM l JOIN r ON l.k = r.k",
        ], new HashSet<string>(["j"], StringComparer.Ordinal));
        for (var i = 0; i < 500; i++)
        {
            p.Table("l").Insert(i % 50, new string('x', 40) + i);
        }

        for (var i = 0; i < 50; i++)
        {
            p.Table("r").Insert(i, i);
        }

        p.Step();

        var join = Assert.Single(p.Circuit.CollectStateFootprint(), o => o.Name.Contains("Join", StringComparison.Ordinal));
        var left = Assert.Single(join.Parts, part => part.Part.Contains("left", StringComparison.OrdinalIgnoreCase));
        var right = Assert.Single(join.Parts, part => part.Part.Contains("right", StringComparison.OrdinalIgnoreCase));
        Assert.Equal(500, left.Rows);
        Assert.Equal(50, right.Rows);
        // 500 rows carrying a 40+ character string against 50 two-int rows.
        Assert.True(left.Bytes > 4 * right.Bytes, $"left {left.Bytes} B vs right {right.Bytes} B");
        Assert.True(left.Bytes > 500 * 40, $"left {left.Bytes} B is smaller than its string payload");
    }

    [Fact]
    public void Census_FindsTheNWayRegionAndTheCrossViewArrangement()
    {
        var p = CompileTagged(StarSql, new HashSet<string>(["v3", "v2"], StringComparer.Ordinal));
        LoadStar(p);

        var views = StateAttribution.ViewsOf(p.Circuit);
        Assert.NotNull(views);
        var model = new StateAttribution.Model(views!);
        var census = StateAttribution.Census(model, p.Circuit, maxExamples: 10);

        Assert.Equal(3, census.InnerJoins);
        Assert.Equal(1, census.NWayInner);
        Assert.Equal(0, census.NWaySingleKey); // two different keys: not Feldera's star shape
        Assert.True(census.ShareableBaseCross >= 1, "a by a_id is read by a join in both views");

        // Every stateful operator is tagged, and the report attributes an intermediate trace to v3.
        var report = StateAttribution.Report(p.Circuit);
        Assert.NotNull(report);
        Assert.Contains("intermediate join trace", report);
        Assert.Contains("NWAY_INNER_JOIN (k>=3) 1", report);
        Assert.Contains("n-way inner regions: intermediates", report);

        // The runtime-type split: each intermediate trace's types add up to the part's bytes.
        Assert.Contains("-- largest intermediate join traces, by runtime type --", report);
        var parts = p.Circuit.CollectStateFootprint(byType: true).SelectMany(o => o.Parts).Where(x => x.Bytes > 0).ToList();
        Assert.NotEmpty(parts);
        Assert.All(parts, x =>
        {
            Assert.NotNull(x.Types);
            Assert.Equal(x.Bytes, x.Types!.Sum(t => t.Bytes));
            Assert.Equal(x.Objects, x.Types!.Sum(t => t.Objects));
        });
        Assert.All(p.Circuit.CollectStateFootprint().SelectMany(o => o.Parts), x => Assert.Null(x.Types));
    }

    [Fact]
    public void ReadingABlockedJoinsMetrics_KeepsNoDecodedCopy()
    {
        // RetainedRows counts a blocked trace's keys by decoding it; the decoded copy (every cell a
        // managed object) must not stay cached beside the blocks, or the profiler that reads the
        // metric inflates the very state it reports.
        using var _ = DbspNet.Core.Operators.Stateful.Blocks.TraceBlocksMode.Use(join: true, freezeEntries: 64, blockEntries: 64);
        var p = SqlProgram.Compile(
        [
            "CREATE TABLE l (k INT NOT NULL, x VARCHAR NOT NULL)",
            "CREATE TABLE r (k INT NOT NULL, y VARCHAR NOT NULL)",
            "CREATE VIEW j AS SELECT l.x, r.y FROM l JOIN r ON l.k = r.k",
        ], new HashSet<string>(["j"], StringComparer.Ordinal));
        for (var i = 0; i < 2000; i++)
        {
            p.Table("l").Insert(i % 100, "x-" + i);
        }

        for (var i = 0; i < 100; i++)
        {
            p.Table("r").Insert(i, "y-" + i);
        }

        p.Step();

        long Strings() => p.Circuit.CollectStateFootprint(byType: true)
            .Where(o => o.Name.Contains("Join", StringComparison.Ordinal))
            .SelectMany(o => o.Parts).SelectMany(x => x.Types!)
            .Where(t => t.Type is "Utf8String" or "String").Sum(t => t.Objects);

        var before = Strings();
        var join = Assert.Single(p.Circuit.CollectStats(), s => s.Name.Contains("Join", StringComparison.Ordinal));
        Assert.Equal(200, join.RetainedRows); // 100 keys on each side
        Assert.Equal(before, Strings());
        Assert.True(before < 100, $"{before} string objects in blocked join traces");
    }

    [Fact]
    public void Untagged_CompileRecordsNothing()
    {
        // Without DBSPNET_STATE_ATTRIBUTION (or ForceCapture) nothing is captured or tagged.
        if (StateAttribution.Enabled)
        {
            return;
        }

        var p = SqlProgram.Compile(StarSql, new HashSet<string>(["v3"], StringComparer.Ordinal));
        Assert.Null(StateAttribution.ViewsOf(p.Circuit));
        Assert.Null(StateAttribution.Report(p.Circuit));
        Assert.All(Enumerable.Range(0, p.Circuit.Operators.Count), i => Assert.Null(p.Circuit.OperatorTag(i)));
    }

    [Fact]
    public void ProgramPath_ShareArrangements_BuildsOneArrangementAndMatchesUnshared()
    {
        // Two inner joins reading all of dim on the same key in ONE view: the per-view detection the
        // program path now runs (opt-in) shares dim's arrangement between them.
        string[] sql =
        [
            "CREATE TABLE dim (k INT NOT NULL, v0 INT NOT NULL, v1 VARCHAR NOT NULL)",
            "CREATE TABLE f0 (k INT NOT NULL, a INT NOT NULL)",
            "CREATE TABLE f1 (k INT NOT NULL, a INT NOT NULL)",
            "CREATE VIEW s AS SELECT t.a, dim.k, dim.v0, dim.v1 FROM f0 t JOIN dim ON t.k = dim.k "
            + "UNION ALL SELECT t.a, dim.k, dim.v0, dim.v1 FROM f1 t JOIN dim ON t.k = dim.k",
        ];
        var views = new HashSet<string>(["s"], StringComparer.Ordinal);
        var shared = SqlProgram.Compile(sql, views, options: new CompileOptions { ShareArrangements = true });
        var unshared = SqlProgram.Compile(sql, views);
        Assert.Contains(shared.Circuit.Operators, o => o is IIntrospectable { MetricName: "Arrange" });
        Assert.DoesNotContain(unshared.Circuit.Operators, o => o is IIntrospectable { MetricName: "Arrange" });

        var rnd = new Random(7);
        var live = new List<(string Table, object?[] Row)>();
        for (var tick = 0; tick < 30; tick++)
        {
            for (var n = rnd.Next(0, 6); n > 0; n--)
            {
                (string, object?[]) entry = rnd.Next(3) switch
                {
                    0 => ("dim", [rnd.Next(10), rnd.Next(100), "d" + rnd.Next(5)]),
                    1 => ("f0", [rnd.Next(10), rnd.Next(100)]),
                    _ => ("f1", [rnd.Next(10), rnd.Next(100)]),
                };
                live.Add(entry);
                shared.Table(entry.Item1).Insert(entry.Item2);
                unshared.Table(entry.Item1).Insert(entry.Item2);
            }

            if (live.Count > 0 && rnd.Next(3) == 0)
            {
                var victim = live[rnd.Next(live.Count)];
                live.Remove(victim);
                shared.Table(victim.Table).Delete(victim.Row);
                unshared.Table(victim.Table).Delete(victim.Row);
            }

            shared.Step();
            unshared.Step();
            Assert.Equal(unshared.Outputs["s"].CurrentView, shared.Outputs["s"].CurrentView);
        }
    }
}
