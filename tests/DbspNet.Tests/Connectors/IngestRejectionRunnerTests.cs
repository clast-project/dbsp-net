// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.CompilerServices;
using Apache.Arrow;
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.Connectors;

/// <summary>
/// A rejected batch does not poison the runner (docs/design-data-errors.md, "Fix the poison
/// regardless of policy"). An <see cref="InputContractException"/> raised before the step changed no
/// state: the runner discards whatever the version had already queued, fails the drain with the
/// rejection, and keeps its cursor on that version, so every later drain meets it again. Recovery
/// replays the journal, which never holds the rejected version, so it succeeds.
/// </summary>
public sealed class IngestRejectionRunnerTests
{
    // The contract under DBSPNET_INGEST_ERRORS=reject, where a row error fails its whole batch
    // (docs/design-data-errors.md); quarantine, the default, is IngestQuarantineTests'.
    public IngestRejectionRunnerTests() => DbspNet.Sql.Compiler.IngestErrorPolicyMode.Current = DbspNet.Sql.Compiler.IngestErrorPolicy.Reject;

    private static readonly string[] ProgramSql =
    [
        "CREATE TABLE t (a INT NOT NULL, b INT NOT NULL)",
        "CREATE VIEW totals AS SELECT a, SUM(b) AS s, COUNT(*) AS c FROM t GROUP BY a",
    ];

    private static readonly HashSet<string> Views = new(["totals"], StringComparer.Ordinal);

    private static SqlSchema TwoInts() =>
        new([new SchemaColumn("a", new SqlIntegerType(false)), new SchemaColumn("b", new SqlIntegerType(false))]);

    private static RecordBatch Rows(params (int A, int B)[] rows) =>
        new RecordBatch.Builder()
            .Append("a", false, new Int32Array.Builder().AppendRange(rows.Select(r => r.A)).Build())
            .Append("b", false, new Int32Array.Builder().AppendRange(rows.Select(r => r.B)).Build())
            .Build();

    // A batch the contract rejects: a NULL in NOT NULL column b (a row error), or an Int64 column for
    // INT column b (a batch error).
    private static RecordBatch Bad(bool batchError) =>
        batchError
            ? new RecordBatch.Builder()
                .Append("a", false, new Int32Array.Builder().Append(9).Build())
                .Append("b", false, new Int64Array.Builder().Append(9).Build())
                .Build()
            : new RecordBatch.Builder()
                .Append("a", false, new Int32Array.Builder().Append(9).Build())
                .Append("b", true, new Int32Array.Builder().AppendNull().Build())
                .Build();

    /// <summary>A source whose versions are lists of Arrow batches; a test may replace a version (a
    /// fixed upstream table).</summary>
    private sealed class BatchSource(List<List<RecordBatch>> versions) : IInputConnector
    {
        public List<List<RecordBatch>> Versions { get; } = versions;

        public string Name => "t";

        public IConnectorOffset InitialOffset => LongOffset.Before;

        public IConnectorOffset ParseOffset(string serialized) => LongOffset.Parse(serialized);

        public ValueTask<SqlSchema> ResolveSchemaAsync(SqlSchema? declared, CancellationToken cancellationToken) =>
            ValueTask.FromResult(declared ?? TwoInts());

        public ValueTask<IConnectorOffset?> LatestOffsetAsync(CancellationToken cancellationToken) =>
            ValueTask.FromResult<IConnectorOffset?>(Versions.Count == 0 ? null : new LongOffset(Versions.Count - 1));

        public ValueTask<InputBatch?> NextAsync(IConnectorOffset from, CancellationToken cancellationToken)
        {
            var idx = ((LongOffset)from).Value + 1;
            return ValueTask.FromResult<InputBatch?>(idx >= Versions.Count
                ? null
                : new InputBatch(Content(Versions[(int)idx]), new LongOffset(idx), idx == Versions.Count - 1));
        }

        private static async IAsyncEnumerable<VersionBatch> Content(List<RecordBatch> batches)
        {
            foreach (var b in batches)
            {
                await Task.Yield();
                yield return new VersionBatch(b, Enumerable.Repeat(1L, b.Length).ToArray());
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static Dictionary<string, ZSet<StructuralRow, Z64>> Oracle(params (int A, int B)[] rows)
    {
        var p = SqlProgram.Compile(ProgramSql, Views);
        p.Inputs["t"].Push(rows.Select(r => (new object?[] { r.A, r.B }, 1L)).ToList());
        p.Step();
        return Views.ToDictionary(v => v, v => p.Outputs[v].CurrentView, StringComparer.Ordinal);
    }

    public static TheoryData<int, bool, bool> Cases()
    {
        var data = new TheoryData<int, bool, bool>();
        foreach (var workers in new[] { 1, 3 })
        {
            foreach (var batchError in new[] { false, true })
            {
                foreach (var journal in new[] { false, true })
                {
                    data.Add(workers, batchError, journal);
                }
            }
        }

        return data;
    }

    /// <summary>
    /// Version 1 streams a good batch, then a rejected one: the drain fails with the rejection, the
    /// runner is not poisoned, and the good batch it had queued is discarded (else the fixed version
    /// below would count it twice). Each later drain fails again on the same version; recovery
    /// succeeds and does not poison. Once the upstream version is fixed, the drain ends equal to an
    /// uninterrupted run.
    /// </summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public async Task RejectedVersion_DoesNotPoison_AndLeavesNoQueuedInput(int workers, bool batchError, bool journal)
    {
        var source = new BatchSource(
        [
            [Rows((1, 10), (2, 5))],
            [Rows((1, 20)), Bad(batchError), Rows((3, 7))],
        ]);
        var store = journal ? new SnapshotCheckpointStore(new InMemoryTableFileSystem()) : null;
        var policy = journal ? new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 3 } : null;
        ProgramRunner r;
        if (workers == 1)
        {
            r = await ProgramRunner.CreateAsync(
                SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance), [source], [], store, policy);
        }
        else
        {
            Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, workers, out var pp, ArrowSqlSnapshotCodecs.Instance));
            r = await ProgramRunner.CreateAsync(pp!, [source], [], store, policy);
        }

        try
        {
            await r.RestoreAsync();

            for (var attempt = 0; attempt < 2; attempt++)
            {
                var e = await Assert.ThrowsAsync<InputContractException>(async () => await r.RunBatchAsync());
                Assert.Equal(batchError ? IngestErrorCode.ArrowType : IngestErrorCode.NullInNotNull, e.Code);
                Assert.False(r.Poisoned);
            }

            await r.RecoverAsync();
            Assert.False(r.Poisoned);
            await Assert.ThrowsAsync<InputContractException>(async () => await r.RunBatchAsync());
            Assert.False(r.Poisoned);

            source.Versions[1] = [Rows((1, 20)), Rows((3, 7))];
            await r.RunBatchAsync();
            foreach (var (view, expected) in Oracle((1, 10), (2, 5), (1, 20), (3, 7)))
            {
                var got = workers == 1 ? r.Program!.Outputs[view].CurrentView : r.ParallelProgram!.Outputs[view].CurrentView;
                Assert.True(expected.Equals(got), $"{view}: {FailStopTests.Show(got)} ≠ {FailStopTests.Show(expected)}");
            }
        }
        finally
        {
            // RecoverAsync replaced the parallel program: dispose whichever is current, so its
            // workers stop even when an assertion fails.
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>The single-query <see cref="PipelineRunner"/> stops the same way, on both its drains.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PipelineRunner_RejectedVersion_DoesNotPoison(bool pipelined)
    {
        var source = new BatchSource(
        [
            [Rows((1, 10))],
            [Rows((1, 20)), Bad(batchError: false)],
        ]);
        const string sql = "SELECT a, SUM(b) AS s FROM t GROUP BY a";
        var r = await PipelineRunner.CreateAsync(
            new Catalog(),
            new (IInputConnector, SqlSchema?)[] { (source, TwoInts()) },
            cat => PlanToCircuit.Compile(
                ((SelectPlan)new Resolver(cat).Resolve(DbspNet.Sql.Parser.Parser.ParseStatement(sql))).Query,
                options: new CompileOptions { StoredOutput = true }),
            System.Array.Empty<IOutputConnector>());
        await Assert.ThrowsAsync<InputContractException>(async () =>
        {
            if (pipelined)
            {
                await r.DrainPipelinedAsync();
            }
            else
            {
                await r.DrainAsync();
            }
        });

        // Version 0 stepped before the rejection (in pipelined mode, the reader rejects version 1
        // after the engine took version 0).
        Assert.Equal(1L, r.Query.CurrentView.WeightOf(new StructuralRow([1, 10L])).Value);

        // Not poisoned (DrainAsync would throw DbspPoisonedException): once the version is fixed the
        // next drain takes it, and only it (the cursor stayed on it), and the rejected attempt's
        // queued batch is gone.
        source.Versions[1] = [Rows((1, 20))];
        Assert.Equal(1L, await r.DrainAsync());
        Assert.Equal(1L, r.Query.CurrentView.WeightOf(new StructuralRow([1, 30L])).Value);
        Assert.Equal(1, r.Query.CurrentView.Count);
    }
}
