// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Apache.Arrow;
using DbspNet.Arrow;
using DbspNet.Connectors.Abstractions;
using DbspNet.Connectors.EngineeredWood;
using DbspNet.Core.Collections;
using DbspNet.Persistence;
using DbspNet.Persistence.IO.Local;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.Connectors;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.Expressions;
using EngineeredWood.IO;
using EwLocalFs = EngineeredWood.IO.Local.LocalTableFileSystem;
using Schema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.Persistence.CrashLoops;

/// <summary>
/// The crash loops' Delta configurations (docs/design-robustness.md, Phase 2 "Exactly-once end to
/// end"): the workload's tables as Delta tables, read one version per batch by
/// <see cref="DeltaInputConnector"/>, and three Delta sinks written by the runner — a Truncate and a
/// Changelog sink on the grouped view <c>g</c>, an Incremental sink on the join <c>j</c>. The sinks'
/// file system reports every mutation to the child's fault hook, so a kill lands in a data file or
/// in the Delta log commit as well as in the checkpoint.
/// </summary>
internal static class CrashDelta
{
    /// <summary>A unique id per row, so a delete removes exactly one copy. The runner binds the
    /// program's columns by name and ignores it.</summary>
    public const string IdColumn = "__id";

    public static readonly (string Name, string View, OutputMode Mode)[] Sinks =
    [
        ("g-truncate", "g", OutputMode.Truncate),
        ("g-changelog", "g", OutputMode.Changelog),
        ("j-incremental", "j", OutputMode.Incremental),
    ];

    public static string SourceDir(string root, string table) => Path.Combine(root, "src", table);

    public static string SinkRoot(string root) => Path.Combine(root, "out");

    public static string SinkDir(string root, string sink) => Path.Combine(SinkRoot(root), sink);

    private static readonly ConcurrentDictionary<(int, int), Task<string>> Oracles = new();

    /// <summary>
    /// Write the stream's every version as Delta tables under <paramref name="root"/>: table version
    /// b + 1 is batch b (version 0 is the empty create), each one commit of the batch's deletes and
    /// inserts, with the change data feed on so a delete reads back as one.
    /// </summary>
    public static async Task WriteSourcesAsync(string root, int seed, int batches)
    {
        var data = CrashWorkload.Batches(seed, batches);
        var program = SqlProgram.Compile(CrashWorkload.Statements, CrashWorkload.Views);
        long nextId = 0;
        for (var ti = 0; ti < CrashWorkload.Tables.Length; ti++)
        {
            var name = CrashWorkload.Tables[ti];
            var schema = new Schema([.. program.Inputs[name].Schema.Columns, new SchemaColumn(IdColumn, new SqlBigintType(false))]);
            var dir = SourceDir(root, name);
            Directory.CreateDirectory(dir);
            using var table = await DeltaTable.CreateAsync(
                new EwLocalFs(dir),
                ArrowSchemaBridge.ToArrow(schema),
                configuration: new Dictionary<string, string> { ["delta.enableChangeDataFeed"] = "true" });
            var live = new List<(long Id, StructuralRow Row)>();
            foreach (var batch in data)
            {
                var deletes = new List<LiteralValue>();
                var inserts = new List<object?[]>();
                foreach (var (row, weight) in batch[ti])
                {
                    var key = new StructuralRow(row);
                    if (weight < 0)
                    {
                        var at = live.FindIndex(l => l.Row.Equals(key));
                        deletes.Add(LiteralValue.Of(live[at].Id));
                        live.RemoveAt(at);
                    }
                    else
                    {
                        var id = nextId++;
                        live.Add((id, key));
                        inserts.Add([.. row, id]);
                    }
                }

                await using var txn = table.StartTransaction();
                if (deletes.Count > 0)
                {
                    await txn.DeleteAsync(Expressions.In(IdColumn, [.. deletes]));
                }

                if (inserts.Count > 0)
                {
                    await txn.WriteAsync([ArrowTestData.Batch(schema, [.. inserts])]);
                }

                await txn.CommitAsync();
            }
        }
    }

    /// <summary>The sinks the child writes, on a file system that reports each mutation.</summary>
    public static IOutputConnector[] Outputs(string root, Action<LocalFileOp, string> mutating) =>
    [
        .. Sinks.Select(s =>
        {
            var dir = SinkDir(root, s.Name);
            Directory.CreateDirectory(dir);
            return (IOutputConnector)new DeltaOutputConnector(s.View, new FaultingFileSystem(new EwLocalFs(dir), dir, mutating), s.Mode);
        }),
    ];

    /// <summary>Every sink's rows, rendered and sorted, one line each: sink, row. A changelog row
    /// keeps its operation and batch id.</summary>
    public static async Task<string> DumpSinksAsync(string root)
    {
        var sb = new StringBuilder();
        foreach (var (name, _, _) in Sinks)
        {
            foreach (var row in await RowsAsync(SinkDir(root, name)))
            {
                sb.Append(name).Append('\t').Append(row).Append('\n');
            }
        }

        return sb.ToString();
    }

    private static async Task<List<string>> RowsAsync(string dir)
    {
        using var table = await DeltaTable.OpenAsync(new EwLocalFs(dir));
        var rows = new List<string>();
        await foreach (var batch in table.ReadAllAsync(null, CancellationToken.None))
        {
            for (var i = 0; i < batch.Length; i++)
            {
                rows.Add(string.Join('|', Enumerable.Range(0, batch.ColumnCount).Select(c => Cell(batch.Column(c), i))));
            }
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    private static string Cell(IArrowArray column, int i) => column.IsNull(i) ? "∅" : column switch
    {
        Int32Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
        Int64Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
        StringArray a => a.GetString(i),
        _ => throw new NotSupportedException($"a crash-loop sink column of type {column.GetType().Name}"),
    };

    /// <summary>
    /// The sinks of the stream run uninterrupted (no store), over the same Delta sources. Checked
    /// on its own first: the changelog, added up, is the truncate sink's view.
    /// </summary>
    public static Task<string> OracleAsync(string sourcesRoot, int seed, int batches) =>
        Oracles.GetOrAdd((seed, batches), async _ =>
        {
            var root = Path.Combine(Path.GetTempPath(), "dbspnet-crash-delta-oracle-" + Guid.NewGuid().ToString("N")[..12]);
            try
            {
                var program = SqlProgram.Compile(CrashWorkload.Statements, CrashWorkload.Views);
                var inputs = Inputs(sourcesRoot);
                var runner = await ProgramRunner.CreateAsync(program, [.. inputs], Outputs(root, (_, _) => { }));
                for (var b = 1; b <= batches; b++)
                {
                    foreach (var input in inputs)
                    {
                        input.Cap = b;
                    }

                    await runner.RunBatchAsync();
                }

                var changelog = new Dictionary<string, long>(StringComparer.Ordinal);
                foreach (var row in await RowsAsync(SinkDir(root, "g-changelog")))
                {
                    var cells = row.Split('|');
                    var data = string.Join('|', cells[..^2]);
                    changelog[data] = changelog.GetValueOrDefault(data) + (cells[^2] == "i" ? 1 : -1);
                }

                var integrated = changelog.Where(kv => kv.Value != 0).SelectMany(kv => Enumerable.Repeat(kv.Key, (int)kv.Value)).Order(StringComparer.Ordinal);
                if (!integrated.SequenceEqual(await RowsAsync(SinkDir(root, "g-truncate"))))
                {
                    throw new InvalidOperationException("crash-loop Delta oracle: the changelog, added up, is not the truncate sink's view");
                }

                return await DumpSinksAsync(root);
            }
            finally
            {
                Directory.Delete(root, recursive: true);
            }
        });

    /// <summary>The workload's sources, capped as the owner reveals the stream.</summary>
    public static List<CappedInput> Inputs(string root) =>
        [.. CrashWorkload.Tables.Select(t => new CappedInput(new DeltaInputConnector(t, SourceDir(root, t))))];

    /// <summary>A Delta source that shows versions 1..<see cref="Cap"/> only: batch b is version b,
    /// and the empty create (version 0) is skipped, so every batch is one tick per table. Every
    /// version shows until the owner caps it, as a journal replay after a restore needs.</summary>
    internal sealed class CappedInput(DeltaInputConnector inner) : IInputConnector
    {
        public int Cap { get; set; } = int.MaxValue;

        public string Name => inner.Name;

        public IConnectorOffset InitialOffset { get; } = new LongOffset(0);

        public ValueTask<Schema> ResolveSchemaAsync(Schema? declared, CancellationToken cancellationToken) =>
            inner.ResolveSchemaAsync(declared, cancellationToken);

        public IConnectorOffset ParseOffset(string serialized) => inner.ParseOffset(serialized);

        public async ValueTask<IConnectorOffset?> LatestOffsetAsync(CancellationToken cancellationToken) =>
            await inner.LatestOffsetAsync(cancellationToken) is LongOffset latest ? new LongOffset(Math.Min(latest.Value, Cap)) : null;

        public ValueTask<InputBatch?> NextAsync(IConnectorOffset from, CancellationToken cancellationToken) =>
            ((LongOffset)from).Value >= Cap ? ValueTask.FromResult<InputBatch?>(null) : inner.NextAsync(from, cancellationToken);

        public ValueTask DisposeAsync() => inner.DisposeAsync();
    }

    /// <summary>An engineered-wood file system that calls <c>mutating</c> before each mutation,
    /// with the file's full path, as <see cref="LocalFileFaults"/> does for DbspNet's own.</summary>
    private sealed class FaultingFileSystem(ITableFileSystem inner, string root, Action<LocalFileOp, string> mutating) : ITableFileSystem
    {
        public PathNameConstraints PathConstraints => inner.PathConstraints;

        private string Full(string path) => Path.GetFullPath(Path.Combine(root, path));

        public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken cancellationToken = default) =>
            inner.ListAsync(prefix, cancellationToken);

        public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken cancellationToken = default) =>
            inner.OpenReadAsync(path, cancellationToken);

        public async ValueTask<ISequentialFile> CreateAsync(string path, bool overwrite = false, CancellationToken cancellationToken = default)
        {
            var full = Full(path);
            mutating(LocalFileOp.Create, full);
            return new FaultingFile(await inner.CreateAsync(path, overwrite, cancellationToken).ConfigureAwait(false), full, mutating);
        }

        public ValueTask DeleteAsync(string path, CancellationToken cancellationToken = default)
        {
            mutating(LocalFileOp.Delete, Full(path));
            return inner.DeleteAsync(path, cancellationToken);
        }

        public ValueTask<bool> ExistsAsync(string path, CancellationToken cancellationToken = default) =>
            inner.ExistsAsync(path, cancellationToken);

        public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default) =>
            inner.ReadAllBytesAsync(path, cancellationToken);

        public ValueTask<bool> TryWriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
        {
            mutating(LocalFileOp.WriteFile, Full(path));
            return inner.TryWriteAllBytesAsync(path, data, cancellationToken);
        }

        public ValueTask WriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
        {
            mutating(LocalFileOp.WriteFile, Full(path));
            return inner.WriteAllBytesAsync(path, data, cancellationToken);
        }
    }

    /// <summary>A file <see cref="FaultingFileSystem"/> created: each write and flush, and its
    /// completion (which publishes it), call <c>mutating</c> first, as <see cref="LocalSequentialFile"/>
    /// does. A dispose without completion only discards what was staged, so it is not a mutation.</summary>
    private sealed class FaultingFile(ISequentialFile inner, string path, Action<LocalFileOp, string> mutating) : ISequentialFile
    {
        public long Position => inner.Position;

        public ValueTask WriteAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
        {
            mutating(LocalFileOp.Write, path);
            return inner.WriteAsync(data, cancellationToken);
        }

        public ValueTask FlushAsync(CancellationToken cancellationToken = default)
        {
            mutating(LocalFileOp.Flush, path);
            return inner.FlushAsync(cancellationToken);
        }

        public ValueTask CompleteAsync(CancellationToken cancellationToken = default)
        {
            mutating(LocalFileOp.Close, path);
            return inner.CompleteAsync(cancellationToken);
        }

        public void Dispose() => inner.Dispose();

        public ValueTask DisposeAsync() => inner.DisposeAsync();
    }
}
