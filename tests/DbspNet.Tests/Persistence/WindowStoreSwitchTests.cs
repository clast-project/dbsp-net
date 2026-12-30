// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// A window operator checkpoints as its store's files or as rows, whichever it holds
// (docs/design-bounded-memory.md §3g), and which one it holds is a setting (DBSPNET_TRACE_BLOCKS, the trace
// family). So a program restarted under the other setting finds the other form. Required, for a framed SUM,
// a running COUNT, LAG, ROW_NUMBER and a TOP-K, with large partitions (chunks) and small ones (the record):
// after the switch, on as many workers or on others, every view equals that of a program that never stopped,
// and goes on doing so; and the checkpoint taken after it restores under either setting.
using System.Reflection;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;
using Xunit;

namespace DbspNet.Tests.Persistence;

public class WindowStoreSwitchTests
{
    private const int Large = 4; // partitions 0..3: 30 rows each, chunks of 4; partitions 10..29 have 2

    private static readonly string[] Sql =
    [
        "CREATE TABLE t (a INT NOT NULL, b INT NOT NULL)",
        "CREATE VIEW ws AS SELECT a, b, SUM(b) OVER (PARTITION BY a ORDER BY b RANGE BETWEEN 5 PRECEDING AND CURRENT ROW) AS s FROM t",
        "CREATE VIEW wc AS SELECT a, b, COUNT(*) OVER (PARTITION BY a ORDER BY b) AS n FROM t",
        "CREATE VIEW lg AS SELECT a, b, LAG(b) OVER (PARTITION BY a ORDER BY b) AS p FROM t",
        "CREATE VIEW rk AS SELECT a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) AS r FROM t",
        "CREATE VIEW tk AS SELECT a, b FROM (SELECT a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) AS r FROM t) q WHERE r <= 2",
    ];

    private static readonly HashSet<string> Views = new(["ws", "wc", "lg", "rk", "tk"], StringComparer.Ordinal);

    private static ParallelCompiledProgram Compile(int workers, bool blocks, bool spine = false)
    {
        using var mode = TraceBlocksMode.Use(join: blocks, window: blocks);
        using var chunks = TraceBlocksMode.UseChunks(promoteRows: 8, chunkRows: 4);
        var options = spine ? new CompileOptions { TraceFamily = TraceFamily.Spine } : new CompileOptions();
        Assert.True(SqlProgram.TryCompileParallel(Sql, Views, workers, out var p, ArrowSqlSnapshotCodecs.Instance, options));
        return p!;
    }

    private static void Load(ParallelCompiledProgram p)
    {
        p.Table("t").Push(
        [
            .. from a in Enumerable.Range(0, Large) from i in Enumerable.Range(0, 30) select (new object?[] { a, a + (i * 7 % 61) }, 1L),
            .. from a in Enumerable.Range(10, 20) from i in Enumerable.Range(0, 2) select (new object?[] { a, a + (i * 9) }, 1L),
        ]);
        p.Step();
    }

    // Two steps: rows before, between and behind those there, a delete, and a new partition.
    private static void Go(ParallelCompiledProgram p, int round)
    {
        foreach (var a in new[] { 0, 1, 10, 11, 12, 40 + round })
        {
            p.Table("t").Push([([a, -1 - round], 1L), ([a, a + 3 + round], 1L), ([a, 99 + round], 1L)]);
        }

        p.Step();
        p.Table("t").Push([([2, 2 + (round * 7)], -1L), ([13 + round, 13 + round], -1L)]);
        p.Step();
    }

    private static string Digest(ParallelCompiledProgram p) =>
        string.Join("\n", Views.Order(StringComparer.Ordinal).Select(v => v + ": " + string.Join(" ",
            p.Outputs[v].CurrentView.Select(e => FormattableString.Invariant($"{e.Key}*{e.Value}")).Order(StringComparer.Ordinal))));

    [Theory]
    [InlineData(2, 2, true, false)] // blocks on, then off
    [InlineData(2, 3, true, false)]
    [InlineData(3, 2, true, false)]
    [InlineData(2, 2, false, true)] // and off, then on
    [InlineData(2, 3, false, true)]
    [InlineData(2, 2, true, true, true)] // the spine family holds rows too
    public async Task ARestoreUnderTheOtherSetting_KeepsTheWindows(int from, int to, bool before, bool after, bool spine = false)
    {
        using var layout = StateLayout.Use(true);
        var fs = new InMemoryTableFileSystem();
        using var twin = Compile(from, before);
        Load(twin);
        using (var first = Compile(from, before))
        {
            Load(first);
            await ParallelSnapshot.WriteAsync(first.Circuit, fs);
        }

        using var second = Compile(to, after, spine);
        if (from != to)
        {
            Assert.Equal(from, await ParallelReshard.RewriteAsync(fs, second));
        }

        await ParallelSnapshot.ReadAsync(second.Circuit, fs);
        Go(twin, 0);
        Go(second, 0);
        Assert.Equal(Digest(twin), Digest(second));

        // The checkpoint after the switch is whole, whoever reads it.
        await ParallelSnapshot.WriteAsync(second.Circuit, fs);
        Go(twin, 1);
        foreach (var blocks in new[] { false, true })
        {
            using var third = Compile(to, blocks);
            await ParallelSnapshot.ReadAsync(third.Circuit, fs);
            Go(third, 1);
            Assert.Equal(Digest(twin), Digest(third));
        }
    }

    // Which form an operator holds is the setting's, whichever it can read.
    [Theory]
    [InlineData(true, false, 5)]
    [InlineData(false, false, 0)]
    [InlineData(true, true, 0)]
    public void AnOperatorHoldsBlocks_WhenTheSettingsSaySo(bool blocks, bool spine, int stores)
    {
        using var p = Compile(1, blocks, spine);
        Assert.Equal(stores, p.Circuit.Replicas[0].Operators.Count(o =>
            o.GetType().GetField("_store", BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(o) is OrderedPartitionStore));
    }
}
