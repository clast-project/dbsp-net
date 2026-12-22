// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Types;
using DbspNet.Connectors.Abstractions;
using DbspNet.Connectors.EngineeredWood;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.IO.Local;
using Xunit;
using ArrowSchema = Apache.Arrow.Schema;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.Connectors;

/// <summary>
/// A lowered ROW leaf read from a nested Delta source whose change feed comes back as a
/// slice at a non-zero offset. engineered-wood 0.5.0 returns the rows a deletion vector
/// keeps as slices of the decoded batch (its #1193/#1208), so a DELETE that keeps a
/// trailing run of a file hands <see cref="NestedArrowResolver.Extract"/> struct and leaf
/// arrays at an offset. Before the fix that threw; the delete rows must also carry the
/// ancestor-struct nulls at the right rows, or they fail to cancel their inserts.
/// </summary>
public sealed class NestedDeltaDeletionVectorTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "dbspnet-nested-dv-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    private static readonly StructType CType = new(new List<Field> { new("x", Int32Type.Default, nullable: true) });

    private static readonly ArrowSchema SourceArrow = new ArrowSchema.Builder()
        .Field(new Field("id", Int32Type.Default, nullable: false))
        .Field(new Field("c", CType, nullable: true))
        .Build();

    // ids 1..10, c.x = 10 * id, with the struct c null at ids 5 and 8 (inside the run the
    // delete below keeps, so offset misalignment or a lost ancestor null shows).
    private static readonly HashSet<int> NullStructAt = new() { 5, 8 };

    private static RecordBatch SourceBatch()
    {
        const int n = 10;
        var id = new Int32Array.Builder();
        var x = new Int32Array.Builder();
        var validity = new ArrowBuffer.BitmapBuilder();
        for (var i = 1; i <= n; i++)
        {
            id.Append(i);
            x.Append(10 * i);
            validity.Append(!NullStructAt.Contains(i));
        }

        var c = new StructArray(CType, n, new IArrowArray[] { x.Build() }, validity.Build(), nullCount: NullStructAt.Count);
        return new RecordBatch(SourceArrow, new IArrowArray[] { id.Build(), c }, n);
    }

    private static ZSet<StructuralRow, Z64> Expected(params int[] ids)
    {
        var b = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var i in ids)
        {
            b.Add(new StructuralRow(new object?[] { i, NullStructAt.Contains(i) ? null : (object)(10 * i) }), Z64.One);
        }

        return b.Build();
    }

    [Fact]
    public async Task Nested_leaf_survives_a_deletion_vector_delete_sliced_at_an_offset()
    {
        var srcDir = Path.Combine(_root, "source");
        Directory.CreateDirectory(srcDir);
        var src = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(srcDir), SourceArrow, enableDeletionVectors: true, cancellationToken: CancellationToken.None);
        await src.WriteAsync(new[] { SourceBatch() }, DeltaWriteMode.Append, CancellationToken.None);

        // Delete ids 3..10: a deletion vector on the one file, and a delete feed of its
        // trailing 8 rows in one run, i.e. one slice at offset 2.
        var (deleted, _) = await src.DeleteAsync(
            batch =>
            {
                var ids = (Int32Array)batch.Column(0);
                var b = new BooleanArray.Builder();
                for (var i = 0; i < batch.Length; i++)
                {
                    b.Append(ids.GetValue(i) >= 3);
                }

                return b.Build();
            },
            CancellationToken.None);
        Assert.Equal(8, deleted);
        Assert.True(src.CurrentSnapshot.ActiveFiles.Values.Any(f => f.DeletionVector is not null), "the delete must leave a deletion vector");
        src.Dispose();

        var declared = new SqlSchema(
        [
            new SchemaColumn("id", new SqlIntegerType(false)),
            new SchemaColumn("c.x", new SqlIntegerType(true)),
        ]);
        var input = new DeltaInputConnector("src", srcDir);
        var runner = await PipelineRunner.CreateAsync(
            new Catalog(),
            new (IInputConnector, SqlSchema?)[] { (input, declared) },
            cat =>
            {
                var plan = ((SelectPlan)new Resolver(cat).Resolve(Parser.ParseStatement("SELECT * FROM src"))).Query;
                return PlanToCircuit.Compile(plan, snapshotCodecs: null, new CompileOptions { StoredOutput = true });
            },
            System.Array.Empty<IOutputConnector>());

        await runner.DrainAsync();

        var expected = Expected(1, 2);
        Assert.True(runner.Query.CurrentView.Equals(expected), $"view={runner.Query.CurrentView}");
        await input.DisposeAsync();
    }
}
