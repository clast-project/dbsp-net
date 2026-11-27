// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;
using Xunit;

namespace DbspNet.Tests.Connectors;

/// <summary>
/// A whole-trace checkpoint of a blocked trace decodes it to write it; the decoded copy (every cell
/// a managed object) must not stay cached beside the blocks after the save, or every checkpointing
/// run holds a second, much larger copy of its join and aggregate state until the next change.
/// </summary>
public class CheckpointRetentionTests
{
    private static readonly string[] Sql =
    [
        "CREATE TABLE l (k INT NOT NULL, x VARCHAR NOT NULL)",
        "CREATE TABLE r (k INT NOT NULL, y VARCHAR NOT NULL)",
        "CREATE VIEW j AS SELECT l.x, r.y FROM l JOIN r ON l.k = r.k",
        "CREATE VIEW g AS SELECT x, COUNT(*) AS n FROM l GROUP BY x",
    ];

    [Fact]
    public async Task Checkpoint_OfBlockedTraces_KeepsNoDecodedCopy()
    {
        using var _ = TraceBlocksMode.Use(join: true, freezeEntries: 64, blockEntries: 64, aggregate: true);
        using var layout = StateLayout.Use(false); // the whole-trace (single-stream) save is what decodes
        var views = new HashSet<string>(["j", "g"], System.StringComparer.Ordinal);
        var p = SqlProgram.Compile(Sql, views, snapshotCodecs: ArrowSqlSnapshotCodecs.Instance);
        for (var i = 0; i < 2000; i++)
        {
            p.Table("l").Insert(i % 100, "x-" + i);
        }

        for (var i = 0; i < 100; i++)
        {
            p.Table("r").Insert(i, "y-" + i);
        }

        p.Step();

        // Decoded rows: a StructuralRow per entry and a Utf8String per VARCHAR cell. (A checkpoint
        // also leaves a few .NET strings behind, such as persisted file names, so those don't count.)
        long DecodedRows() => p.Circuit.CollectStateFootprint(byType: true)
            .Where(o => o.Name.Contains("Join", System.StringComparison.Ordinal) || o.Name.Contains("Aggregate", System.StringComparison.Ordinal))
            .SelectMany(o => o.Parts).SelectMany(x => x.Types!)
            .Where(t => t.Type is "Utf8String" or "StructuralRow").Sum(t => t.Objects);

        var before = DecodedRows();
        var fs = new InMemoryTableFileSystem();
        await new SnapshotCheckpointStore(fs).SaveAsync(p.Circuit, [], CancellationToken.None);
        Assert.Equal(before, DecodedRows());
        Assert.True(before < 100, $"{before} decoded row objects in blocked traces before the checkpoint");

        // The checkpoint is still whole: a fresh program restored from it matches.
        var restored = SqlProgram.Compile(Sql, views, snapshotCodecs: ArrowSqlSnapshotCodecs.Instance);
        Assert.NotNull(await new SnapshotCheckpointStore(fs).TryRestoreAsync(restored.Circuit, CancellationToken.None));
        p.Table("r").Insert(100, "y-100");
        restored.Table("r").Insert(100, "y-100");
        p.Table("l").Insert(100, "x-new");
        restored.Table("l").Insert(100, "x-new");
        p.Step();
        restored.Step();
        Assert.Equal(p.Outputs["j"].CurrentView, restored.Outputs["j"].CurrentView);
        Assert.Equal(p.Outputs["g"].CurrentView, restored.Outputs["g"].CurrentView);
    }
}
