// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using DbspNet.Arrow;
using DbspNet.Cluster;
using DbspNet.Connectors.Abstractions;
using DbspNet.Connectors.EngineeredWood;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Configuration;
using DbspNet.Server;
using DbspNet.Sql.Compiler;
using EngineeredWood.DeltaLake.Table;

namespace DbspNet.Benchmarks;

/// <summary>
/// A program over Delta tables, TPC-DI's above all, for a cluster of processes (docs/design-distributed.md, D9 and §6.5). Compiled and fed as <see cref="DbspNetEngine"/> does it: the same options from the same row
/// counts, the smallest input first, and one tick for each version of a table. Every process reads all rows. After a batch each digests its own workers' rows of every output, and the digests add up
/// (<see cref="TpcdiGate.Sum"/>).
/// </summary>
/// <remarks>Batch <c>b</c> is version <c>b - 1</c> of every table that has one, as in the gate's data. The engine would find the versions when they are there; here they are fixed before the first tick, so a batch is not
/// what had come by then.</remarks>
internal sealed class DeltaProgramWorkload(DeltaProgramWorkload.Arguments arguments) : IClusterWorkload, IDisposable
{
    internal const string Name = "delta-program";

    /// <param name="Spec">The program's spec (<see cref="TpcdiGate.Program"/>).</param>
    /// <param name="DataRoot">Where its tables are.</param>
    /// <param name="Batches">How many at most; null: all that are there.</param>
    /// <param name="Delta">Whether each process also writes its rows as Delta tables, and digests what it reads back from them.</param>
    internal sealed record Arguments(string Spec, string DataRoot, int? Batches = null, bool Delta = false)
    {
        public override string ToString() => JsonSerializer.Serialize(this);
    }

    /// <summary>What a process says after a batch, in a file.</summary>
    /// <param name="Views">The digests of its workers' rows.</param>
    /// <param name="PeakRssGiB">Until the batch's last tick had run, before any of this.</param>
    /// <param name="Digest">How long the digests took, in seconds.</param>
    /// <param name="Written">And the writing of each view, if any was written.</param>
    internal sealed record Output(SortedDictionary<string, TpcdiGate.ViewDigest> Views, double PeakRssGiB, double Digest, SortedDictionary<string, double> Written);

    private const int DigestRows = 16 * 1024;

    private readonly ProgramSpec _spec = TpcdiGate.Program(arguments.Spec, arguments.DataRoot, "");
    private readonly Dictionary<string, DeltaInputConnector> _inputs = new(StringComparer.Ordinal);
    private readonly HashSet<string> _ends = new(StringComparer.Ordinal); // the last tick of each batch

    internal static IClusterWorkload Make(string name, string arguments) => name == Name
        ? new DeltaProgramWorkload(JsonSerializer.Deserialize<Arguments>(arguments)!)
        : throw new ArgumentException($"no workload {name}", nameof(name));

    internal static int BatchOf(TickInput tick) => int.Parse(tick.Version.AsSpan(0, tick.Version.IndexOf('/', StringComparison.Ordinal)), CultureInfo.InvariantCulture);

    internal static string OutputPath(string directory, int batch, int firstWorker) =>
        Path.Combine(directory, string.Create(CultureInfo.InvariantCulture, $"batch-{batch}-from-worker-{firstWorker}.json"));

    public ClusterInput Fix() => FixAsync().GetAwaiter().GetResult();

    private async Task<ClusterInput> FixAsync()
    {
        // By table, for each version: the rows that came with it; null if that cannot be told from the log.
        var rows = new Dictionary<string, List<long?>>(StringComparer.Ordinal);
        var counts = new Dictionary<string, long>(StringComparer.Ordinal); // when the program is compiled, which is before batch 2
        foreach (var input in _spec.Inputs)
        {
            using var table = await DeltaTable.OpenAsync(new HeldBackCommits(input.Uri)).ConfigureAwait(false);
            var versions = rows[input.Table] = [];
            IReadOnlyCollection<string> before = [];
            long? total = 0;
            for (var version = 0L; version <= table.CurrentSnapshot.Version && versions.Count < (arguments.Batches ?? int.MaxValue); version++)
            {
                var snapshot = await table.GetSnapshotAtVersionAsync(version).ConfigureAwait(false);
                var now = DeltaRowCounts.Of(snapshot);
                // A file's key has its deletion vector's id in it, so a version that deletes rows lacks a file of the one before, as one that rewrites files does.
                var counted = before.All(snapshot.ActiveFiles.ContainsKey);
                versions.Add(counted ? now - total : null);
                (before, total) = ([.. snapshot.ActiveFiles.Keys], now);
                if (version == 0 && now is > 0 and var n)
                {
                    counts[input.Table] = n;
                }
            }
        }

        var order = DbspNetSettings.Current.InputsBySize ? InputOrder.Order(_spec.Inputs, i => i.Table, counts) : _spec.Inputs;
        var ticks = new List<TickInput>();
        for (var batch = 1; batch <= rows.Values.Max(v => v.Count); batch++)
        {
            ticks.AddRange(order.Where(i => rows[i.Table].Count >= batch).Select(i => new TickInput(
                string.Create(CultureInfo.InvariantCulture, $"{batch}/{i.Table}"), null,
                [new TableVersion(i.Table, (batch - 1).ToString(CultureInfo.InvariantCulture), rows[i.Table][batch - 1])])));
        }

        return new ClusterInput(ticks, counts);
    }

    public ParallelCompiledProgram Compile(ExecutionShape shape, ClusterInput input)
    {
        _ends.UnionWith(input.Ticks.GroupBy(BatchOf).Select(b => b.Last().Version));
        var settings = DbspNetSettings.Current;
        var broadcast = BroadcastJoins.ChooseAsync(
            BroadcastJoins.WithHints(input.RowCounts!, settings.BroadcastViews), settings.BroadcastMaxRows, checkpoint: null, CancellationToken.None).GetAwaiter().GetResult();
        var computed = DbspNetEngine.ComputedViews(_spec);
        if (!SqlProgram.TryCompileParallel(
            _spec.Program, computed, shape, out var program, snapshotCodecs: null, DbspNetEngine.Options(broadcast, settings.GatherSubqueryPairs),
            DbspNetEngine.NumericStringCoercion, DbspNetEngine.Nulls, DbspNetEngine.Dialect))
        {
            throw new NotSupportedException("views that do not shard: " + string.Join("; ", SqlProgram.ParallelBlockers(
                _spec.Program, computed, numericStringCoercion: DbspNetEngine.NumericStringCoercion, nullCollation: DbspNetEngine.Nulls, dialect: DbspNetEngine.Dialect).Select(b => b.View)));
        }

        if (program!.UsesClock)
        {
            program.Dispose();
            throw new NotSupportedException("the program reads NOW(), and nobody has fixed a clock for its ticks");
        }

        foreach (var source in _spec.Inputs)
        {
            var connector = _inputs[source.Table] = new DeltaInputConnector(source.Table, new HeldBackCommits(source.Uri));
            connector.ResolveSchemaAsync(program.Table(source.Table).Schema, CancellationToken.None).AsTask().GetAwaiter().GetResult();
        }

        return program;
    }

    public long Read(ParallelCompiledProgram program, TickInput tick, TableVersion table) => ReadAsync(program, table).GetAwaiter().GetResult();

    private async Task<long> ReadAsync(ParallelCompiledProgram program, TableVersion table)
    {
        var version = long.Parse(table.Version, CultureInfo.InvariantCulture);
        var batch = await _inputs[table.Table].NextAsync(new LongOffset(version - 1), CancellationToken.None).ConfigureAwait(false)
            ?? throw new InvalidDataException($"table {table.Table} has no version {version}, which it had when the cluster started");
        var (rows, input) = (0L, program.Table(table.Table));
        await foreach (var part in batch.Content.ConfigureAwait(false))
        {
            if (part.WeightErrors is { Count: > 0 } errors)
            {
                throw errors[0];
            }

            input.PushArrow(part.Batch, part.Weights);
            rows += part.Batch.Length;
        }

        // The engine would go on, with the row in error_view. Here every process would put it there.
        if (program.IngestErrorStats().FirstOrDefault(s => s.Table == table.Table && s.IngestErrors > 0) is { } refused)
        {
            throw new InvalidDataException($"rows of version {version} of table {table.Table} were refused: {refused}");
        }

        return rows;
    }

    public void Write(ParallelCompiledProgram program, TickInput tick, IReadOnlyList<int> workers, string? directory)
    {
        if (directory is null || !_ends.Contains(tick.Version))
        {
            return;
        }

        var (peak, batch) = (TpcdiGate.PeakRssGiB(), BatchOf(tick));
        var views = new SortedDictionary<string, TpcdiGate.ViewDigest>(StringComparer.Ordinal);
        var written = new SortedDictionary<string, double>(StringComparer.Ordinal);
        var start = Stopwatch.GetTimestamp();
        foreach (var name in _spec.Outputs.Select(o => o.View))
        {
            var view = program.Outputs[name];
            if (arguments.Delta)
            {
                var began = Stopwatch.GetTimestamp();
                var to = Path.Combine(directory, string.Create(CultureInfo.InvariantCulture, $"batch-{batch}-from-worker-{workers[0]}"), name);
                WriteDeltaAsync(name, view, to).GetAwaiter().GetResult();
                written[name] = Stopwatch.GetElapsedTime(began).TotalSeconds;
                views[name] = TpcdiGate.DigestViewAsync(to).GetAwaiter().GetResult();
            }
            else
            {
                views[name] = Digest(view);
            }
        }

        // Written whole, and then given its name, so that nobody reads half of it.
        var path = OutputPath(directory, batch, workers[0]);
        Directory.CreateDirectory(directory);
        File.WriteAllText(path + ".new", JsonSerializer.Serialize(new Output(views, peak, Stopwatch.GetElapsedTime(start).TotalSeconds - written.Values.Sum(), written)));
        File.Move(path + ".new", path, overwrite: true);
    }

    // The workers' rows as they are, with their weights: one worker can hold a row less than nothing if another holds it more than once.
    private static TpcdiGate.ViewDigest Digest(ParallelProgramOutput view)
    {
        var shards = view.LocalViews;
        var parts = new TpcdiGate.ViewDigest[shards.Count];
        Parallel.For(0, shards.Count, w =>
        {
            var digest = new TpcdiGate.TableDigest(perColumn: true);
            foreach (var rows in shards[w].Chunk(DigestRows))
            {
                using var batch = ArrowExtensions.AssembleRows(view.Schema, [.. rows.Select(r => (object)r.Key)], []).Rows;
                digest.Add(batch, [.. rows.Select(r => r.Value.Value)]);
            }

            parts[w] = new TpcdiGate.ViewDigest(digest.Rows, TpcdiGate.Hex(digest.Hash), digest.Columns()!);
        });
        return TpcdiGate.Sum(parts);
    }

    /// <summary>The rows of a process's workers as a table. What one worker holds less than nothing is taken from what the others hold.</summary>
    internal static IReadOnlyCollection<KeyValuePair<StructuralRow, Z64>> TableRows(string name, IEnumerable<IEnumerable<KeyValuePair<StructuralRow, Z64>>> workers)
    {
        var rows = workers.SelectMany(s => s).ToList();
        if (!rows.Exists(r => r.Value.Value < 0))
        {
            return rows; // equal rows of two workers are written one after the other
        }

        var sums = new Dictionary<StructuralRow, Z64>();
        foreach (var (row, weight) in rows)
        {
            sums[row] = sums.TryGetValue(row, out var sum) ? sum + weight : weight;
        }

        return sums.Values.All(w => w.Value >= 0)
            ? [.. sums.Where(r => r.Value.Value != 0)]
            : throw new NotSupportedException($"this process holds a row of view {name} less than nothing, so its rows are no table by themselves");
    }

    private static async Task WriteDeltaAsync(string name, ParallelProgramOutput view, string directory)
    {
        var rows = TableRows(name, view.LocalViews);
        Directory.CreateDirectory(directory);
        var sink = new DeltaOutputConnector(name, directory);
        await using (sink.ConfigureAwait(false))
        {
            await sink.BindSchemaAsync(view.Schema, CancellationToken.None).ConfigureAwait(false);
            var arrow = ArrowExtensions.ToArrowView(view.Schema, rows);
            using var batch = arrow.Rows;
            await sink.WriteViewAsync(batch, arrow.Weights, 1, CancellationToken.None).ConfigureAwait(false);
        }
    }

    public void Dispose()
    {
        foreach (var input in _inputs.Values)
        {
            input.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }

        _inputs.Clear();
    }
}
