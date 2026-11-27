// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// Switching DBSPNET_STATE_LAYOUT between checkpoints (issue #4's third flip criterion): a snapshot
// written in the single-stream layout restores under the runs layout and checkpoints on from there,
// and a runs snapshot restores with the layout switched back off (the opt-out). Readers recognise
// either format by the file trailer; this checks the whole program, not one codec.
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;
using Xunit;

namespace DbspNet.Tests.Persistence;

public class LayoutMigrationTests
{
    private static readonly string[] Sql =
    [
        "CREATE TABLE l (k INT NOT NULL, x VARCHAR NOT NULL, v INT NOT NULL)",
        "CREATE TABLE r (k INT NOT NULL, y VARCHAR NOT NULL)",
        "CREATE VIEW j AS SELECT l.x, r.y, l.v FROM l JOIN r ON l.k = r.k",
        "CREATE VIEW g AS SELECT x, COUNT(*) AS n, SUM(v) AS s FROM l GROUP BY x",
        "CREATE VIEW d AS SELECT DISTINCT k, y FROM r",
        "CREATE VIEW t AS SELECT k, x, v FROM (SELECT k, x, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, x) AS rn FROM l) s WHERE rn <= 2",
    ];

    private static readonly HashSet<string> Views = new(["j", "g", "d", "t"], StringComparer.Ordinal);

    private static CompiledProgram Compile(bool blocked)
    {
        // Small freeze/block sizes put every eligible trace in blocks; otherwise all state is managed.
        using var blocks = blocked
            ? TraceBlocksMode.Use(join: true, freezeEntries: 16, blockEntries: 8, aggregate: true, view: true, distinct: true, window: true)
            : TraceBlocksMode.Use(join: false, aggregate: false, view: false, distinct: false, window: false);
        return SqlProgram.Compile(Sql, Views, ArrowSqlSnapshotCodecs.Instance);
    }

    private static void Tick(CompiledProgram p, int tick)
    {
        var rng = new Random(tick);
        for (var i = 0; i < (tick == 0 ? 400 : 40); i++)
        {
            p.Table("l").Insert(rng.Next(0, 50), "x" + rng.Next(0, 30), rng.Next(0, 100));
        }

        for (var i = 0; i < (tick == 0 ? 60 : 6); i++)
        {
            p.Table("r").Insert(rng.Next(0, 60), "y" + rng.Next(0, 8));
        }

        if (tick > 0)
        {
            // Retract some of the previous tick's rows, so restored state is changed, not only grown.
            var old = new Random(tick - 1);
            for (var i = 0; i < 15; i++)
            {
                p.Table("l").Delete(old.Next(0, 50), "x" + old.Next(0, 30), old.Next(0, 100));
            }
        }

        p.Step();
    }

    private static string Digest(CompiledProgram p) =>
        string.Join("\n", Views.Order(StringComparer.Ordinal).Select(v => v + ": " + string.Join("; ",
            p.Outputs[v].CurrentView.Select(e => string.Join("|", Enumerable.Range(0, p.Outputs[v].Schema.Count).Select(i => FormattableString.Invariant($"{e.Key[i]}"))) + "#" + e.Value.Value)
                .Order(StringComparer.Ordinal))));

    private static async Task<CompiledProgram> RestoreAsync(InMemoryTableFileSystem fs, bool blocked, bool runs)
    {
        using var layout = StateLayout.Use(runs);
        var p = Compile(blocked);
        Assert.NotNull(await new SnapshotCheckpointStore(fs).TryRestoreAsync(p.Circuit, CancellationToken.None));
        return p;
    }

    private static async Task SaveAsync(InMemoryTableFileSystem fs, CompiledProgram p, bool runs)
    {
        using var layout = StateLayout.Use(runs);
        await new SnapshotCheckpointStore(fs).SaveAsync(p.Circuit, [], CancellationToken.None);
    }

    private static async Task<int> RunFilesAsync(InMemoryTableFileSystem fs)
    {
        var n = 0;
        await foreach (var _ in fs.ListAsync("runs/", CancellationToken.None))
        {
            n++;
        }

        return n;
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_single_stream_snapshot_restores_and_checkpoints_on_under_runs(bool blocked)
    {
        var fs = new InMemoryTableFileSystem();
        var twin = Compile(blocked);
        var p = Compile(blocked);
        for (var tick = 0; tick < 3; tick++)
        {
            Tick(p, tick);
            Tick(twin, tick);
        }

        await SaveAsync(fs, p, runs: false);
        Assert.Equal(0, await RunFilesAsync(fs));

        // Single-stream snapshot, restored with runs on; it changes, then checkpoints as runs.
        var r1 = await RestoreAsync(fs, blocked, runs: true);
        Tick(r1, 3);
        Tick(twin, 3);
        Assert.Equal(Digest(twin), Digest(r1));
        await SaveAsync(fs, r1, runs: true);
        Assert.True(await RunFilesAsync(fs) > 0, "the checkpoint after the migration wrote no run files");

        // That runs checkpoint restores (lazily) and carries on, and a further delta checkpoint too.
        var r2 = await RestoreAsync(fs, blocked, runs: true);
        Tick(r2, 4);
        Tick(twin, 4);
        Assert.Equal(Digest(twin), Digest(r2));
        await SaveAsync(fs, r2, runs: true);

        // The opt-out: the runs snapshot restores with the layout switched back off, and the next
        // checkpoint is single-stream again.
        var r3 = await RestoreAsync(fs, blocked, runs: false);
        Tick(r3, 5);
        Tick(twin, 5);
        Assert.Equal(Digest(twin), Digest(r3));
        await SaveAsync(fs, r3, runs: false);

        var r4 = await RestoreAsync(fs, blocked, runs: false);
        Tick(r4, 6);
        Tick(twin, 6);
        Assert.Equal(Digest(twin), Digest(r4));
    }
}
