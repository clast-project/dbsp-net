// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using DbspNet.Arrow;
using DbspNet.Connectors.Abstractions;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.Runs;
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
    /// <param name="chaos">Checkpoint chaos: also run a serial and a parallel runner that checkpoint
    /// through a <see cref="SnapshotCheckpointStore"/> under the plan's policies, crash after the plan's
    /// batches (after the commit, or between the output write and the commit), and restart as a fresh
    /// compile with fresh sinks (the parallel one possibly re-sharded). Each must match the uninterrupted
    /// serial runner after every batch it has caught up on. False: the plain oracle.</param>
    /// <param name="planForTest">Oracle self-tests only: the chaos plan, given the batch count, in place of
    /// the seed's (and with it, <see cref="ChaosPlan.Sabotage"/>).</param>
    public static async Task<Outcome> RunAsync(
        RandomProgram program, int workers, bool chaos = false, Func<int, ChaosPlan>? planForTest = null)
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
        var schemas = tables.ToDictionary(t => t, t => serial.Inputs[t].Schema, StringComparer.Ordinal);
        List<IInputConnector> Inputs() =>
            [.. tables.Select(t => (IInputConnector)new ScriptedInput(t, schemas[t], versions[t]))];

        var serialSinks = program.Views.Select(v => new MemorySink(v.Name)).ToList();
        var parallelSinks = program.Views.Select(v => new MemorySink(v.Name)).ToList();
        var serialRunner = await ProgramRunner.CreateAsync(serial, Inputs(), [.. serialSinks]);
        var parallelRunner = await ProgramRunner.CreateAsync(parallel, Inputs(), [.. parallelSinks]);

        var ends = BatchEnds(program);
        var refused = new List<string>();
        ChaosPlan? plan = null;
        var checkpointed = new List<CheckpointedRunner>();
        try
        {
            if (chaos)
            {
                plan = planForTest?.Invoke(ends.Count) ?? PlanFor(program, workers);
                try
                {
                    checkpointed.Add(await CheckpointedRunner.CreateAsync(statements, viewSet, program.Views, 1, plan.Serial, plan.Policies[0], Inputs, plan.Sabotage)
                        ?? throw new InvalidOperationException("the serial compile cannot refuse"));
                }
                catch (Exception ex) when (CheckpointRefusal.IsIntervalState(ex))
                {
                    // The parallel compile with codecs builds the same operators, so it refuses too.
                    refused.Add(CheckpointRefusal.IntervalState);
                    return new Outcome(null, null, refused, 0);
                }

                if (await CheckpointedRunner.CreateAsync(statements, viewSet, program.Views, workers, plan.Parallel, plan.Policies[1], Inputs, plan.Sabotage) is { } cp)
                {
                    checkpointed.Add(cp);
                }
                else
                {
                    refused.Add("checkpointed parallel runner");
                }
            }

            var pending = tables.ToDictionary(x => x, _ => new Queue<IReadOnlyList<(object?[] Row, long Weight)>>(), StringComparer.Ordinal);
            var t = 0;
            // The runners take a start tick (no input) in the first batch that has no source version
            // when they have not stepped yet (ProgramRunner.DrainAsync).
            var stepped = false;
            for (var batch = 0; batch < ends.Count; batch++)
            {
                // A runner that crashed before committing the previous batch redoes it on its own first,
                // as the uninterrupted runner drained it. Drained together with this batch's versions,
                // round robin, the two batches would interleave into states the uninterrupted run never
                // passed through, and a transient error there would be a false divergence.
                foreach (var c in checkpointed.Where(c => c.Behind))
                {
                    try
                    {
                        await c.CatchUpAsync();
                    }
                    catch (Exception ex)
                    {
                        return Diverge($"batch {batch - 1}: {c.Label} failed redoing the batch it crashed before committing: {Describe(ex)}");
                    }

                    if (c.TickCount != serialRunner.TickCount)
                    {
                        return Diverge($"batch {batch - 1}: {c.Label} redid it to tick {c.TickCount}, the serial runner is at {serialRunner.TickCount}");
                    }
                }

                for (; t < ends[batch]; t++)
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

                var chaosErrors = new List<(string Label, Exception Error)>();
                foreach (var c in checkpointed)
                {
                    try
                    {
                        await c.RunBatchAsync(batch);
                    }
                    catch (Exception ex)
                    {
                        chaosErrors.Add((c.Label, ex));
                    }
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

                if (serialError is not null || parallelError is not null || batchError is not null || chaosErrors.Count > 0)
                {
                    if (serialError is not null && parallelError is not null && batchError is not null
                        && chaosErrors.Count == checkpointed.Count
                        && ProgramOracle.AgreedError([batchError, serialError, parallelError, .. chaosErrors.Select(c => c.Error)]) is { } agreed)
                    {
                        return new Outcome(null, agreed, refused, 0) { Plan = plan };
                    }

                    return Diverge(
                        $"batch {batch}: an error in some runs only, or not one recognized data error\n    serial runner: {Describe(serialError)}\n"
                        + $"    parallel runner: {Describe(parallelError)}\n    batch oracle: {Describe(batchError)}\n"
                        + string.Concat(checkpointed.Select(c => $"    {c.Label}: {Describe(chaosErrors.FirstOrDefault(x => x.Label == c.Label).Error)}\n"))
                        + string.Concat(chaosErrors.Take(1).Select(c => "    first checkpointed runner error's stack:\n" + ProgramOracle.Root(c.Error).StackTrace)));
                }

                var startTick = !stepped && steps == 0 ? 1 : 0;
                if (serialTicks != steps + startTick)
                {
                    return Diverge($"batch {batch}: the serial runner ran {serialTicks} ticks for {steps} source versions{(startTick == 1 ? " and a start tick" : "")}");
                }

                stepped |= serialTicks > 0;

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

                foreach (var c in checkpointed)
                {
                    // A runner that crashed before committing this batch restarted where its last commit
                    // left it (checked in RunBatchAsync); it redoes this batch alone before the next one.
                    if (c.Behind)
                    {
                        continue;
                    }

                    if (c.TickCount != serialRunner.TickCount)
                    {
                        return Diverge($"batch {batch}: {c.Label} is at tick {c.TickCount}, the serial runner at {serialRunner.TickCount}");
                    }

                    for (var i = 0; i < program.Views.Count; i++)
                    {
                        var v = program.Views[i].Name;
                        var s = Cells.Canonical(serial.Outputs[v].CurrentView);
                        var got = c.View(v);
                        if (!Cells.Same(s, got))
                        {
                            return Diverge($"batch {batch}, view {v}: {c.Label} ≠ serial runner\n" + Cells.Diff(s, got));
                        }

                        // Fresh sinks after a restart are written by the next batch (the whole view first).
                        if (!c.SinksFresh && !Cells.Same(got, c.Sinks[i].Contents))
                        {
                            return Diverge($"batch {batch}, view {v}: {c.Label}'s sink ≠ its view\n" + Cells.Diff(got, c.Sinks[i].Contents));
                        }
                    }
                }
            }

            return new Outcome(null, null, refused, 0)
            {
                Plan = plan,
                NonEmptyViews = program.Views.Count(v => serial.Outputs[v.Name].CurrentView.Count > 0),
                ChaosEvents = checkpointed.Sum(c => c.Executed),
            };
        }
        finally
        {
            foreach (var c in checkpointed)
            {
                c.Dispose();
            }
        }

        static string Describe(Exception? e) => e is null ? "ok" : ProgramOracle.Root(e).GetType().Name + ": " + ProgramOracle.Root(e).Message;

        Outcome Diverge(string message) => new(message, null, refused, 0) { Plan = plan };
    }

    /// <summary>The ticks that end each runner batch: grouped by the program's own randomness, so the
    /// grouping replays too.</summary>
    internal static List<int> BatchEnds(RandomProgram program)
    {
        var r = new Random(unchecked((int)program.Seed) ^ 0x5bd1e995);
        var ends = new List<int>();
        for (var e = 0; e < program.Ticks.Count;)
        {
            e = Math.Min(program.Ticks.Count, e + r.Next(1, 4));
            ends.Add(e);
        }

        return ends;
    }

    /// <summary>The runner chaos plan of <paramref name="program"/>: the one <see cref="RunAsync"/> runs
    /// and a failure message prints.</summary>
    internal static ChaosPlan PlanFor(RandomProgram program, int workers) =>
        ChaosPlan.ForRunners(program, BatchEnds(program).Count, workers);

    /// <summary>
    /// A <see cref="ProgramRunner"/> with a checkpoint store that crashes after the batches its
    /// <see cref="ChaosEvent"/>s name and restarts as a fresh process would: a new compile (at the
    /// event's W), new connectors and sinks, a new store object over the same files, a re-shard when W
    /// changed, then <see cref="ProgramRunner.RestoreAsync"/>.
    /// </summary>
    internal sealed class CheckpointedRunner : IDisposable
    {
        private readonly IReadOnlyList<string> _statements;
        private readonly HashSet<string> _views;
        private readonly IReadOnlyList<ProgramView> _programViews;
        private readonly IReadOnlyList<ChaosEvent> _events;
        private readonly RunnerPolicy _policy;
        private readonly Func<List<IInputConnector>> _inputs;
        private readonly InMemoryTableFileSystem _fs = new();
        private readonly bool _parallel;
        private readonly int _initialWorkers;
        private readonly ChaosSabotage _sabotage;
        private ProgramRunner _runner = null!;
        private CompiledProgram? _serial;
        private ParallelCompiledProgram? _parallelProgram;
        private int _next;

        private CheckpointedRunner(
            IReadOnlyList<string> statements, HashSet<string> views, IReadOnlyList<ProgramView> programViews, int workers,
            IReadOnlyList<ChaosEvent> events, RunnerPolicy policy, Func<List<IInputConnector>> inputs, ChaosSabotage sabotage)
        {
            _sabotage = sabotage;
            _statements = statements;
            _views = views;
            _programViews = programViews;
            _events = events;
            _policy = policy;
            _inputs = inputs;
            _parallel = workers > 1;
            _initialWorkers = workers;
        }

        /// <summary>Null when the parallel compile refuses at one of the plan's worker counts.</summary>
        public static async Task<CheckpointedRunner?> CreateAsync(
            IReadOnlyList<string> statements, HashSet<string> views, IReadOnlyList<ProgramView> programViews, int workers,
            IReadOnlyList<ChaosEvent> events, RunnerPolicy policy, Func<List<IInputConnector>> inputs, ChaosSabotage sabotage = ChaosSabotage.None)
        {
            if (workers > 1)
            {
                foreach (var w in events.Select(e => e.Workers).Append(workers).Distinct())
                {
                    if (!SqlProgram.TryCompileParallel(statements, views, w, out var probe, ArrowSqlSnapshotCodecs.Instance))
                    {
                        return null;
                    }

                    probe!.Dispose();
                }
            }

            var runner = new CheckpointedRunner(statements, views, programViews, workers, events, policy, inputs, sabotage);
            await runner.StartAsync(workers);
            return runner;
        }

        public string Label =>
            $"checkpointed {(_parallel ? $"parallel runner W={_initialWorkers}" : "serial runner")} ({_policy}) [{string.Join("; ", _events)}]";

        /// <summary>Events carried out so far.</summary>
        public int Executed { get; private set; }

        /// <summary>Restarted after this batch and not written since: its sinks are still empty.</summary>
        public bool SinksFresh { get; private set; }

        /// <summary>Crashed before committing this batch, so it is a batch behind until the next one.</summary>
        public bool Behind { get; private set; }

        public List<MemorySink> Sinks { get; private set; } = [];

        public long TickCount => _runner.TickCount;

        public SortedDictionary<string, long> View(string view) =>
            Cells.Canonical(_parallelProgram is { } p ? p.Outputs[view].CurrentView : _serial!.Outputs[view].CurrentView);

        private async Task StartAsync(int workers)
        {
            // A fresh process: nothing carried over but the files.
            var store = new SnapshotCheckpointStore(_fs);
            Sinks = _programViews.Select(v => new MemorySink(v.Name)).ToList();
            if (_parallel)
            {
                if (!SqlProgram.TryCompileParallel(_statements, _views, workers, out var p, ArrowSqlSnapshotCodecs.Instance))
                {
                    throw new InvalidOperationException($"the parallel compile at W={workers} refused a program it accepted before");
                }

                _parallelProgram = p!;
                _runner = await ProgramRunner.CreateAsync(p!, _inputs(), [.. Sinks], store, _policy.ToPolicy());
                await store.ReshardAsync(p!);
            }
            else
            {
                _serial = SqlProgram.Compile(_statements, _views, ArrowSqlSnapshotCodecs.Instance);
                _runner = await ProgramRunner.CreateAsync(_serial, _inputs(), [.. Sinks], store, _policy.ToPolicy());
            }

            if (Executed > 0 && _sabotage == ChaosSabotage.SkipRestore)
            {
                return;
            }

            await _runner.RestoreAsync();
            if (Executed > 0 && _sabotage == ChaosSabotage.CorruptAfterRestart)
            {
                var table = _views.Count == 0 ? "a" : (_parallelProgram?.Inputs.Keys ?? _serial!.Inputs.Keys).Order(StringComparer.Ordinal).First();
                var schema = (_parallelProgram?.Inputs[table].Schema ?? _serial!.Inputs[table].Schema);
                object?[] stray = [.. Enumerable.Range(0, schema.Count).Select(c => c == 0 ? (object?)424242 : null)];
                if (_parallelProgram is { } pp)
                {
                    pp.Table(table).Push([(stray, 1L)]);
                }
                else
                {
                    _serial!.Table(table).Push([(stray, 1L)]);
                }
            }
        }

        public async Task RunBatchAsync(int batch)
        {
            var e = _next < _events.Count && _events[_next].At == batch ? _events[_next] : null;

            // Every checkpoint up to an event is written in that event's layout; after the last, in its.
            var runs = _events.Count == 0 ? StateLayout.Runs : _events[Math.Min(_next, _events.Count - 1)].Runs;
            var before = _runner.TickCount;
            using (StateLayout.Use(runs))
            {
                if (e is { Commit: false })
                {
                    // The batch runs and writes its outputs, and the process dies before the commit.
                    await _runner.DrainAsync();
                    await _runner.WriteOutputsAsync();
                }
                else
                {
                    await _runner.RunBatchAsync();
                }
            }

            SinksFresh = false;
            Behind = false;
            if (e is null)
            {
                return;
            }

            _next++;
            Executed++;
            var committed = e.Commit ? _runner.TickCount : before;
            _parallelProgram?.Dispose();
            _parallelProgram = null;
            _serial = null;
            using (StateLayout.Use(e.Runs))
            {
                await StartAsync(_parallel ? e.Workers : 1);
            }

            if (_runner.TickCount != committed)
            {
                throw new InvalidOperationException($"restarted at tick {_runner.TickCount}, the last commit was at tick {committed}");
            }

            SinksFresh = true;
            Behind = !e.Commit;
        }

        /// <summary>Redo the batch this runner crashed before committing, alone, and commit it.</summary>
        public async Task CatchUpAsync()
        {
            var runs = _events.Count == 0 ? StateLayout.Runs : _events[Math.Min(_next, _events.Count - 1)].Runs;
            using (StateLayout.Use(runs))
            {
                await _runner.RunBatchAsync();
            }

            Behind = false;
            SinksFresh = false;
        }

        public void Dispose() => _parallelProgram?.Dispose();
    }

    /// <summary>A replayable source that serves one scripted version per call, encoded to Arrow by the
    /// engine's own column builder, so the runner's ingest decodes what the engine itself would write.</summary>
    internal sealed class ScriptedInput(string name, SqlSchema schema, IReadOnlyList<IReadOnlyList<(object?[] Row, long Weight)>> versions)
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
