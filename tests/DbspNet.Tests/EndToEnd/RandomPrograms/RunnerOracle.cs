// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using DbspNet.Arrow;
using DbspNet.Connectors.Abstractions;
using DbspNet.Sql.Compiler;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>
/// The runner oracle (docs/design-robustness.md, Phase 1, oracle 2): the same program driven by a
/// <see cref="ProgramRunner"/> over the serial compile and over the parallel compile, through Arrow
/// input connectors and incremental sinks, batch by batch. After every batch the two runners must
/// have run the same number of ticks, every view must agree between them and with the batch oracle,
/// and each runner's sink must hold exactly its view (incremental mode writes the gathered per-tick
/// deltas, summed between writes, so a parallel gather bug shows up there).
/// <para>
/// Well-formed streams only. A runner reads what connectors hand it; a contract violation fails
/// the batch, and what a failed batch leaves behind is Phase 3's question, so violating pushes are
/// left out. A signed stream (negative integrated weights) has no sink representation.
/// </para>
/// </summary>
internal static class RunnerOracle
{
    public static async Task<Outcome> RunAsync(RandomProgram program, int workers)
    {
        if (program.Signed)
        {
            throw new ArgumentException("the runner oracle takes well-formed streams only", nameof(program));
        }

        var statements = program.Statements.ToList();
        var viewSet = new HashSet<string>(program.Views.Select(v => v.Name), StringComparer.Ordinal);
        var serial = SqlProgram.Compile(statements, viewSet);

        // An INTERVAL view column has no Arrow mapping yet (docs/skipped.md, "Type system": INTERVAL
        // is intermediate-only, MonthDayNano deferred), so no sink can take the view.
        if (serial.Outputs.Values.Any(o => o.Schema.Columns.Any(c => c.Type is DbspNet.Sql.TypeSystem.SqlIntervalType)))
        {
            return new Outcome(null, null, ["INTERVAL view column (no Arrow mapping)"], 0);
        }
        if (!SqlProgram.TryCompileParallel(statements, viewSet, workers, out var compiled))
        {
            return new Outcome(null, null, ["parallel program"], 0);
        }

        using var parallel = compiled!;
        var oracle = new BatchOracle(program);
        var tables = serial.Inputs.Keys.Order(StringComparer.Ordinal).ToList();
        var versions = tables.ToDictionary(t => t, _ => new List<IReadOnlyList<(object?[] Row, long Weight)>>(), StringComparer.Ordinal);
        List<IInputConnector> Inputs() =>
            [.. tables.Select(t => (IInputConnector)new ScriptedInput(t, serial.Inputs[t].Schema, versions[t]))];

        var serialSinks = program.Views.Select(v => new MemorySink(v.Name)).ToList();
        var parallelSinks = program.Views.Select(v => new MemorySink(v.Name)).ToList();
        var serialRunner = await ProgramRunner.CreateAsync(serial, Inputs(), [.. serialSinks]);
        var parallelRunner = await ProgramRunner.CreateAsync(parallel, Inputs(), [.. parallelSinks]);

        // Ticks grouped into batches by the program's own randomness, so the grouping replays too.
        var r = new Random(unchecked((int)program.Seed) ^ 0x5bd1e995);
        var pending = tables.ToDictionary(x => x, _ => new Queue<IReadOnlyList<(object?[] Row, long Weight)>>(), StringComparer.Ordinal);
        var t = 0;
        var batch = 0;
        while (t < program.Ticks.Count)
        {
            var end = Math.Min(program.Ticks.Count, t + r.Next(1, 4));
            for (; t < end; t++)
            {
                // One tick's pushes to a table form one version of it.
                foreach (var group in program.Ticks[t].Where(p => !p.Violates).GroupBy(p => p.Table))
                {
                    var changes = group.SelectMany(p => p.Changes).ToList();
                    versions[group.Key].Add(changes);
                    pending[group.Key].Enqueue(changes);
                }
            }

            Exception? serialError = null, parallelError = null, batchError = null;
            long serialTicks = 0, parallelTicks = 0;
            try
            {
                serialTicks = await serialRunner.RunBatchAsync();
            }
            catch (Exception ex)
            {
                serialError = ex;
            }

            try
            {
                parallelTicks = await parallelRunner.RunBatchAsync();
            }
            catch (Exception ex)
            {
                parallelError = ex;
            }

            // The batch oracle steps as the runner drains (ProgramRunner.DrainAsync): rounds over the
            // inputs in order, one version of each source that has one per step, every view
            // evaluated after every step, so an error a version raises and a later version removes
            // still fails the batch, as it does in the runners.
            var expected = new Dictionary<string, SortedDictionary<string, long>>(StringComparer.Ordinal);
            long steps = 0;
            bool progressed;
            do
            {
                progressed = false;
                foreach (var table in tables)
                {
                    if (batchError is not null || !pending[table].TryDequeue(out var changes))
                    {
                        continue;
                    }

                    progressed = true;
                    steps++;
                    oracle.Push(table, changes);
                    try
                    {
                        foreach (var v in oracle.Views)
                        {
                            expected[v] = oracle.View(v);
                        }
                    }
                    catch (Exception ex)
                    {
                        batchError = ex;
                    }
                }
            }
            while (progressed);

            if (steps == 0)
            {
                // A batch of empty ticks: no source has a new version, and the runners do not step.
                try
                {
                    foreach (var v in oracle.Views)
                    {
                        expected[v] = oracle.View(v);
                    }
                }
                catch (Exception ex)
                {
                    batchError = ex;
                }
            }

            if (serialError is not null || parallelError is not null || batchError is not null)
            {
                if (serialError is not null && parallelError is not null && batchError is not null
                    && ProgramOracle.AgreedError([batchError, serialError, parallelError]) is { } agreed)
                {
                    return new Outcome(null, agreed, [], 0);
                }

                return Diverge(
                    $"batch {batch}: an error in some runs only, or not one recognized data error\n    serial runner: {Describe(serialError)}\n"
                    + $"    parallel runner: {Describe(parallelError)}\n    batch oracle: {Describe(batchError)}");
            }

            if (serialTicks != steps)
            {
                return Diverge($"batch {batch}: the serial runner ran {serialTicks} ticks for {steps} source versions");
            }

            if (serialTicks != parallelTicks)
            {
                return Diverge($"batch {batch}: the serial runner ran {serialTicks} ticks, the parallel runner {parallelTicks}");
            }

            for (var i = 0; i < program.Views.Count; i++)
            {
                var v = program.Views[i].Name;
                var s = Cells.Canonical(serial.Outputs[v].CurrentView);
                var p = Cells.Canonical(parallel.Outputs[v].CurrentView);
                if (!Cells.Same(expected[v], s))
                {
                    return Diverge($"batch {batch}, view {v}: serial runner ≠ batch oracle\n" + Cells.Diff(expected[v], s));
                }

                if (!Cells.Same(s, p))
                {
                    return Diverge($"batch {batch}, view {v}: parallel runner W={workers} ≠ serial runner\n" + Cells.Diff(s, p));
                }

                if (!Cells.Same(s, serialSinks[i].Contents))
                {
                    return Diverge($"batch {batch}, view {v}: serial runner's sink ≠ its view\n" + Cells.Diff(s, serialSinks[i].Contents));
                }

                if (!Cells.Same(p, parallelSinks[i].Contents))
                {
                    return Diverge($"batch {batch}, view {v}: parallel runner's sink ≠ its view\n" + Cells.Diff(p, parallelSinks[i].Contents));
                }
            }

            batch++;
        }

        return new Outcome(null, null, [], 0) { NonEmptyViews = program.Views.Count(v => serial.Outputs[v.Name].CurrentView.Count > 0) };

        static string Describe(Exception? e) => e is null ? "ok" : ProgramOracle.Root(e).GetType().Name + ": " + ProgramOracle.Root(e).Message;

        static Outcome Diverge(string message) => new(message, null, [], 0);
    }

    /// <summary>A replayable source that serves one scripted version per call, encoded to Arrow by the
    /// engine's own column builder, so the runner's ingest decodes what the engine itself would write.</summary>
    private sealed class ScriptedInput(string name, SqlSchema schema, IReadOnlyList<IReadOnlyList<(object?[] Row, long Weight)>> versions)
        : IInputConnector
    {
        public string Name => name;

        public IConnectorOffset InitialOffset => LongOffset.Before;

        public IConnectorOffset ParseOffset(string serialized) => LongOffset.Parse(serialized);

        public ValueTask<SqlSchema> ResolveSchemaAsync(SqlSchema? declared, CancellationToken cancellationToken) =>
            ValueTask.FromResult(declared ?? schema);

        public ValueTask<IConnectorOffset?> LatestOffsetAsync(CancellationToken cancellationToken) =>
            ValueTask.FromResult<IConnectorOffset?>(versions.Count == 0 ? null : new LongOffset(versions.Count - 1));

        public ValueTask<InputBatch?> NextAsync(IConnectorOffset from, CancellationToken cancellationToken)
        {
            var idx = ((LongOffset)from).Value + 1;
            if (idx >= versions.Count)
            {
                return ValueTask.FromResult<InputBatch?>(null);
            }

            var version = versions[(int)idx];
            var arrays = new IArrowArray[schema.Count];
            for (var c = 0; c < schema.Count; c++)
            {
                var cells = version.Select(x => x.Row[c] is string s ? DbspNet.Sql.TypeSystem.Utf8String.Of(s) : x.Row[c]).ToArray();
                arrays[c] = ArrowColumns.Build(schema[c].Type, cells);
            }

            var batch = new RecordBatch(ArrowSchemaBridge.ToArrow(schema), arrays, version.Count);
            var weights = version.Select(x => x.Weight).ToArray();
            return ValueTask.FromResult<InputBatch?>(
                new InputBatch(One(new VersionBatch(batch, weights)), new LongOffset(idx), idx == versions.Count - 1));
        }

        private static async IAsyncEnumerable<VersionBatch> One(VersionBatch vb)
        {
            yield return vb;
            await Task.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    /// <summary>An incremental sink in memory: rows by the engine's key, decoded back from Arrow with
    /// the engine's own extractor, so its contents compare cell for cell with the view.</summary>
    internal sealed class MemorySink(string view) : IOutputConnector
    {
        private readonly Dictionary<object, (string Row, long Count)> _rows = [];
        private SqlSchema? _schema;
        private bool _written;

        public string ViewName => view;

        public OutputMode Mode => OutputMode.Incremental;

        public SortedDictionary<string, long> Contents
        {
            get
            {
                var map = new SortedDictionary<string, long>(StringComparer.Ordinal);
                foreach (var (row, count) in _rows.Values)
                {
                    map[row] = map.GetValueOrDefault(row) + count;
                }

                foreach (var k in map.Where(kv => kv.Value == 0).Select(kv => kv.Key).ToList())
                {
                    map.Remove(k);
                }

                return map;
            }
        }

        public ValueTask BindSchemaAsync(SqlSchema viewSchema, CancellationToken cancellationToken)
        {
            _schema = viewSchema;
            return ValueTask.CompletedTask;
        }

        public ValueTask WriteViewAsync(RecordBatch view, long[] weights, long tick, CancellationToken cancellationToken) =>
            throw new NotSupportedException("incremental sink");

        public ValueTask WriteDeltaAsync(RecordBatch delta, long[] weights, long tick, CancellationToken cancellationToken) =>
            throw new NotSupportedException("incremental sink");

        public ValueTask ApplyChangesAsync(
            RecordBatch inserts,
            IReadOnlyList<object> insertKeys,
            IReadOnlyList<(object Key, long Count)> deletes,
            long tick,
            CancellationToken cancellationToken)
        {
            if (!_written)
            {
                _rows.Clear();
                _written = true;
            }

            foreach (var (key, count) in deletes)
            {
                if (!_rows.TryGetValue(key, out var held) || held.Count < count)
                {
                    throw new InvalidOperationException($"sink {view}: delete of {count} copies of a row it holds {held.Count} of");
                }

                _rows[key] = (held.Row, held.Count - count);
                if (held.Count == count)
                {
                    _rows.Remove(key);
                }
            }

            var columns = new object?[_schema!.Count][];
            for (var c = 0; c < columns.Length; c++)
            {
                columns[c] = ArrowColumns.Extract(inserts.Column(c), _schema[c].Type, inserts.Length);
            }

            for (var i = 0; i < inserts.Length; i++)
            {
                var row = new object?[columns.Length];
                for (var c = 0; c < row.Length; c++)
                {
                    row[c] = columns[c][i];
                }

                var key = insertKeys[i];
                var rowKey = Cells.RowKey(row);
                if (_rows.TryGetValue(key, out var held))
                {
                    // Another copy of a row the sink holds must decode to the same row.
                    if (!string.Equals(held.Row, rowKey, StringComparison.Ordinal))
                    {
                        throw new InvalidOperationException($"sink {view}: a copy of {held.Row} under its key decoded as {rowKey}");
                    }

                    _rows[key] = (held.Row, held.Count + 1);
                }
                else
                {
                    _rows[key] = (rowKey, 1);
                }
            }

            return ValueTask.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
