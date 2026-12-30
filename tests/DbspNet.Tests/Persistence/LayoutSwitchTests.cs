// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// One process that switches the state layout between checkpoints (issue #221): a checkpoint in
// streams names no run files, so the cleanup after it deletes them, and the next checkpoint in runs
// must not name them again. Required, with trace blocks on and off, with and without changes in
// between: the last checkpoint restores and carries on as a program that never stopped.
using System.Reflection;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;
using Xunit;
using Xunit.Sdk;

namespace DbspNet.Tests.Persistence;

public class LayoutSwitchTests
{
    private static readonly string[] Tables =
    [
        "CREATE TABLE l (k INT NOT NULL, x VARCHAR NOT NULL, v INT NOT NULL)",
        "CREATE TABLE r (k INT NOT NULL, y VARCHAR NOT NULL)",
    ];

    private static readonly Dictionary<string, string> Views = new(StringComparer.Ordinal)
    {
        ["j"] = "SELECT l.x, r.y, l.v FROM l JOIN r ON l.k = r.k",
        ["g"] = "SELECT k, MAX(v) AS n FROM l GROUP BY k",
        ["d"] = "SELECT DISTINCT k, y FROM r",
        ["t"] = "SELECT k, x, v FROM (SELECT k, x, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, x) AS rn FROM l) s WHERE rn <= 2",
        ["lg"] = "SELECT k, v, LAG(v) OVER (PARTITION BY k ORDER BY v) AS p FROM l",
        ["ws"] = "SELECT k, v, SUM(v) OVER (PARTITION BY k ORDER BY v RANGE BETWEEN 5 PRECEDING AND CURRENT ROW) AS s FROM l",
    };

    // Small blocks and chunks, so every kind of state is in run files; or all of it managed.
    private static T With<T>(bool blocked, Func<T> compile)
    {
        using var blocks = blocked
            ? TraceBlocksMode.Use(join: true, freezeEntries: 16, blockEntries: 8, aggregate: true, view: true, distinct: true, window: true)
            : TraceBlocksMode.Use(join: false, aggregate: false, view: false, distinct: false, window: false);
        using var chunks = TraceBlocksMode.UseChunks(promoteRows: 8, chunkRows: 4);
        return compile();
    }

    private static string[] Sql(IEnumerable<string> views) => [.. Tables, .. views.Select(v => $"CREATE VIEW {v} AS {Views[v]}")];

    private static CompiledProgram Compile(bool blocked, string view) => With(blocked, () =>
        SqlProgram.Compile(Sql([view]), new HashSet<string>([view], StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance));

    private static ParallelCompiledProgram CompileParallel(bool blocked, int workers) => With(blocked, () =>
    {
        Assert.True(SqlProgram.TryCompileParallel(
            Sql(Views.Keys), new HashSet<string>(Views.Keys, StringComparer.Ordinal), workers, out var p, ArrowSqlSnapshotCodecs.Instance));
        return p!;
    });

    // Rows [from, from + n) of both tables, and the first few of l's rows before them deleted.
    private static void Change(int from, int n, Action<string, object?[], bool> push)
    {
        for (var i = from; i < from + n; i++)
        {
            push("l", [i % 20, "x" + i, i], true);
            push("r", [i % 20, "y" + i], true);
        }

        for (var i = Math.Max(0, from - 2); i < from; i++)
        {
            push("l", [i % 20, "x" + i, i], false);
        }
    }

    private static void Tick(CompiledProgram p, int from, int n)
    {
        Change(from, n, (table, row, insert) =>
        {
            if (insert)
            {
                p.Table(table).Insert(row);
            }
            else
            {
                p.Table(table).Delete(row);
            }
        });
        p.Step();
    }

    private static void Tick(ParallelCompiledProgram p, int from, int n)
    {
        Change(from, n, (table, row, insert) =>
        {
            if (insert)
            {
                p.Table(table).Insert(row);
            }
            else
            {
                p.Table(table).Delete(row);
            }
        });
        p.Step();
    }

    /// <summary>Blocks off and on, each view, and 0 or 3 new rows between checkpoints.</summary>
    private sealed class CasesAttribute : DataAttribute
    {
        public override IEnumerable<object[]> GetData(MethodInfo testMethod) =>
            from blocked in new[] { false, true }
            from view in Views.Keys
            from change in new[] { 0, 3 }
            select new object[] { blocked, view, change };
    }

    [Theory]
    [Cases]
    public async Task ACheckpointInRuns_AfterOneInStreams_Restores(bool blocked, string view, int change)
    {
        var fs = new InMemoryTableFileSystem();
        var p = Compile(blocked, view);
        var twin = Compile(blocked, view);
        Tick(p, 0, 600);
        Tick(twin, 0, 600);
        var at = 600;
        foreach (var runs in new[] { true, true, false, true, true })
        {
            if (change > 0)
            {
                Tick(p, at, change);
                Tick(twin, at, change);
                at += change;
            }

            using var layout = StateLayout.Use(runs);
            await Snapshot.WriteAsync(p.Circuit, fs);
            await CheckpointCleanup.WaitAsync(fs);
        }

        // Only now: a restored program pins the runs it reads, and the cleanup would have kept them.
        var restored = Compile(blocked, view);
        await Snapshot.ReadAsync(restored.Circuit, fs);
        foreach (var q in new[] { p, twin, restored })
        {
            Tick(q, at, 7);
        }

        Assert.Equal(twin.Outputs[view].CurrentView, p.Outputs[view].CurrentView);
        Assert.Equal(twin.Outputs[view].CurrentView, restored.Outputs[view].CurrentView);
    }

    /// <summary>Another circuit's checkpoint at the same tick, once the first one's runs are swept, does not write files of the
    /// same names: the first would name them as its own, and restore the other's rows.</summary>
    [Theory]
    [Cases]
    public async Task ACheckpointInRuns_NeverNamesAnotherCircuitsRuns(bool blocked, string view, int change)
    {
        var fs = new InMemoryTableFileSystem();
        async Task Write(CompiledProgram p, bool runs)
        {
            using var layout = StateLayout.Use(runs);
            await Snapshot.WriteAsync(p.Circuit, fs);
            await CheckpointCleanup.WaitAsync(fs);
        }

        var p = Compile(blocked, view);
        var other = Compile(blocked, view);
        Tick(p, 0, 600);
        Tick(other, 5_000, 600);
        await Write(p, runs: true);
        Tick(p, 600, change);
        await Write(p, runs: false);
        await Write(other, runs: true);
        Tick(p, 600 + change, change);
        await Write(p, runs: true);

        var restored = Compile(blocked, view);
        await Snapshot.ReadAsync(restored.Circuit, fs);
        Tick(p, 700, 7);
        Tick(restored, 700, 7);
        Assert.Equal(p.Outputs[view].CurrentView, restored.Outputs[view].CurrentView);
    }

    /// <summary>The parallel checkpoint and a re-shard after it, as in the issue.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AParallelCheckpoint_AfterOneInStreams_RestoresAndReshards(bool blocked)
    {
        var fs = new InMemoryTableFileSystem();
        using var p = CompileParallel(blocked, 3);
        using var twin = CompileParallel(blocked, 2);
        Tick(p, 0, 600);
        Tick(twin, 0, 600);
        var at = 600;
        foreach (var runs in new[] { true, false, true })
        {
            using var layout = StateLayout.Use(runs);
            await ParallelSnapshot.WriteAsync(p.Circuit, fs);
            await CheckpointCleanup.WaitAsync(fs);

            if (at < 606)
            {
                Tick(p, at, 3);
                Tick(twin, at, 3);
                at += 3;
            }
        }

        using var resharded = CompileParallel(blocked, 2);
        Assert.Equal(3, await ParallelReshard.RewriteAsync(fs, resharded));
        await ParallelSnapshot.ReadAsync(resharded.Circuit, fs);
        Tick(resharded, at, 7);
        Tick(twin, at, 7);
        foreach (var view in Views.Keys)
        {
            Assert.Equal(twin.Outputs[view].CurrentView, resharded.Outputs[view].CurrentView);
        }
    }
}
