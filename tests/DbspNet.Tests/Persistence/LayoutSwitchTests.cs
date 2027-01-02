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
using DbspNet.Persistence.IO.Local;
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

    /// <summary>A store opened again under another spelling of its path is the same store: a checkpoint through it takes no name that
    /// is used (as above), and its cleanup keeps the runs that a circuit restored through the other one reads.</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task AStoreUnderAnotherSpelling_IsTheSameStore(bool blocked, bool otherCase)
    {
        if (otherCase && !OperatingSystem.IsWindows())
        {
            return; // another directory
        }

        var root = Path.Combine(Path.GetTempPath(), "dbspnet-spelling-" + Guid.NewGuid().ToString("N"));
        var one = new LocalTableFileSystem(root);
        var two = new LocalTableFileSystem(otherCase ? root.ToUpperInvariant() : root + Path.DirectorySeparatorChar);
        async Task Write(CompiledProgram p, LocalTableFileSystem fs, bool runs)
        {
            using var layout = StateLayout.Use(runs);
            await Snapshot.WriteAsync(p.Circuit, fs);
            await CheckpointCleanup.WaitAsync(fs);
        }

        try
        {
            // Another circuit's checkpoint at the same tick, once the first one's runs are swept.
            var p = Compile(blocked, "g");
            var other = Compile(blocked, "g");
            Tick(p, 0, 600);
            Tick(other, 5_000, 600);
            await Write(p, one, runs: true);
            Tick(p, 600, 3);
            await Write(p, one, runs: false);
            await Write(other, two, runs: true);
            Tick(p, 603, 3);
            await Write(p, one, runs: true);
            var restored = Compile(blocked, "g");
            await Snapshot.ReadAsync(restored.Circuit, two);
            Assert.Equal(p.Outputs["g"].CurrentView, restored.Outputs["g"].CurrentView);

            // The restored circuit reads its runs when it needs them; by then the first one has written them away.
            var twin = Compile(blocked, "g");
            Tick(twin, 0, 600);
            Tick(twin, 600, 3);
            Tick(twin, 603, 3);
            for (var i = 0; i < 6; i++)
            {
                Tick(p, 1_000 + (600 * i), 600);
                await Write(p, one, runs: true);
            }

            Tick(twin, 700, 7);
            Tick(restored, 700, 7);
            Assert.Equal(twin.Outputs["g"].CurrentView, restored.Outputs["g"].CurrentView);
        }
        finally
        {
            TestDirectory.Delete(root);
        }
    }

    /// <summary>After a restart nothing remembers the names. A restored circuit still reads the runs of a snapshot that is gone, and
    /// another circuit's checkpoint at that tick does not write over them.</summary>
    [Theory]
    [Cases]
    public async Task ACheckpointAfterARestart_LeavesTheRunsThatAreThere(bool blocked, string view, int change)
    {
        static async Task Write(CompiledProgram p, InMemoryTableFileSystem fs)
        {
            using var layout = StateLayout.Use(true);
            await Snapshot.WriteAsync(p.Circuit, fs);
            await CheckpointCleanup.WaitAsync(fs);
        }

        var before = new InMemoryTableFileSystem();
        var first = Compile(blocked, view);
        for (var i = 0; i < 5; i++)
        {
            Tick(first, i * 120, 120);
        }

        await Write(first, before);

        // The same files in a store of which this process knows nothing.
        var fs = new InMemoryTableFileSystem();
        await foreach (var file in before.ListAsync(string.Empty))
        {
            await fs.WriteAllBytesAsync(file.Path, await before.ReadAllBytesAsync(file.Path));
        }

        var p = Compile(blocked, view);
        await Snapshot.ReadAsync(p.Circuit, fs);
        var other = Compile(blocked, view);
        for (var i = 0; i < 5; i++)
        {
            Tick(other, 5_000 + (i * 120), 120);
            if (i is 2 or 4)
            {
                await Write(other, fs); // the first of them ends the snapshot p is restored from, the second is at its tick
            }
        }

        Tick(p, 600, change);
        await Write(p, fs);
        var restored = Compile(blocked, view);
        await Snapshot.ReadAsync(restored.Circuit, fs);
        foreach (var q in new[] { p, restored })
        {
            Tick(q, 700, 7);
        }

        Tick(first, 600, change);
        Tick(first, 700, 7);
        Assert.Equal(first.Outputs[view].CurrentView, p.Outputs[view].CurrentView);
        Assert.Equal(first.Outputs[view].CurrentView, restored.Outputs[view].CurrentView);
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
