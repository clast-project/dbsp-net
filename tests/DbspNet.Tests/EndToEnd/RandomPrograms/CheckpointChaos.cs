// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using DbspNet.Connectors.Abstractions;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>Oracle self-tests: how a restart is broken on purpose.</summary>
internal enum ChaosSabotage
{
    None,

    /// <summary>Compile the fresh engine but do not restore it. The engines skip their tick check, so
    /// the view comparison has to notice; the runners keep theirs, which has to notice.</summary>
    SkipRestore,

    /// <summary>Runners: restore correctly, then push one stray row into the restarted program without
    /// stepping. The ticks stay aligned, so only the view comparison can notice.</summary>
    CorruptAfterRestart,
}

/// <summary>What a chaos event does after it checkpoints.</summary>
internal enum ChaosAction
{
    /// <summary>Restore into a freshly compiled engine at the same worker count.</summary>
    Restore,

    /// <summary>Re-shard the checkpoint to another worker count (<see cref="ParallelReshard"/>), then
    /// restore into a freshly compiled engine at that count. Parallel engines only: serial ↔ parallel
    /// is not something the product does (<see cref="ParallelReshard.RewriteAsync"/>).</summary>
    Reshard,
}

/// <summary>
/// One interruption: after tick (or runner batch) <paramref name="At"/>, checkpoint in the given
/// layout, drop the engine, and carry on in a fresh one restored from the checkpoint.
/// </summary>
/// <param name="At">The tick (engine oracle) or batch (runner oracle) after which it happens.</param>
/// <param name="Runs">Write the checkpoint in the run layout (incremental, lazy restore) or the stream layout.</param>
/// <param name="Action">Restore at the same W, or re-shard.</param>
/// <param name="Workers">The worker count after the event (the same as before for a restore; 1 for a serial engine).</param>
/// <param name="Commit">Runner oracle only: whether the batch was committed before the crash. False is a
/// crash between the batch's output write and its commit, so the restored runner redoes that batch.</param>
internal sealed record ChaosEvent(int At, bool Runs, ChaosAction Action, int Workers, bool Commit = true)
{
    public override string ToString() => string.Create(
        CultureInfo.InvariantCulture,
        $"after {At}: {(Commit ? "" : "crash before commit, ")}checkpoint ({(Runs ? "runs" : "stream")}), {(Action == ChaosAction.Reshard ? $"reshard to W={Workers}" : "restore")}");
}

/// <summary>
/// The interruptions of one program's checkpoint-chaos run (docs/design-robustness.md, Phase 1):
/// a pure function of the program's seed, so a failure replays from the seed alone. One or two
/// events per engine; the second checkpoint lands on top of a restored (in the run layout, lazily
/// restored) engine, so an incremental checkpoint after a restore is covered too.
/// </summary>
internal sealed record ChaosPlan(IReadOnlyList<ChaosEvent> Serial, IReadOnlyList<ChaosEvent> Parallel)
{
    /// <summary>Runner oracle only: each checkpointed runner's policy (index 0 serial, 1 parallel).</summary>
    public IReadOnlyList<RunnerPolicy> Policies { get; init; } = [];

    private const int Salt = 0x2c1b3c6d;

    /// <summary>Oracle self-tests only: break the restart on purpose, so a test can show the oracle notices.</summary>
    internal ChaosSabotage Sabotage { get; init; }

    internal bool SkipRestoreForTest => Sabotage == ChaosSabotage.SkipRestore;

    /// <summary>The engine oracle's plan: events after ticks in [0, ticks).</summary>
    public static ChaosPlan ForEngines(RandomProgram program, int workers)
    {
        var r = new Random(unchecked((int)program.Seed ^ Salt));
        return new ChaosPlan(
            Events(r, program.Ticks.Count, 1, parallel: false, runner: false),
            Events(r, program.Ticks.Count, workers, parallel: true, runner: false));
    }

    /// <summary>The runner oracle's plan over <paramref name="batches"/> batches. Events fall after
    /// batches [0, batches - 1), so a batch follows each restart and writes the fresh sinks.</summary>
    public static ChaosPlan ForRunners(RandomProgram program, int batches, int workers)
    {
        var r = new Random(unchecked((int)program.Seed ^ Salt ^ 0x1f));
        var points = Math.Max(0, batches - 1);
        return new ChaosPlan(
            Events(r, points, 1, parallel: false, runner: true),
            Events(r, points, workers, parallel: true, runner: true))
        {
            Policies = [RunnerPolicy.Pick(r), RunnerPolicy.Pick(r)],
        };
    }

    private static List<ChaosEvent> Events(Random r, int points, int workers, bool parallel, bool runner)
    {
        var events = new List<ChaosEvent>();
        if (points == 0)
        {
            return events;
        }

        var count = Math.Min(points, r.Next(1, 3));
        var at = Enumerable.Range(0, points).OrderBy(_ => r.Next()).Take(count).Order().ToList();
        var w = workers;
        foreach (var a in at)
        {
            var runs = r.Next(2) == 0;
            var action = parallel && r.Next(2) == 0 ? ChaosAction.Reshard : ChaosAction.Restore;
            if (action == ChaosAction.Reshard)
            {
                // Another count in 2..5: the reshard moves state between any two W >= 2.
                var others = Enumerable.Range(2, 4).Where(x => x != w).ToList();
                w = others[r.Next(others.Count)];
            }

            var commit = !runner || r.Next(4) != 0;
            events.Add(new ChaosEvent(a, runs, action, w, commit));
        }

        return events;
    }

    public override string ToString() =>
        $"serial [{string.Join("; ", Serial)}], parallel [{string.Join("; ", Parallel)}]"
        + (Policies.Count == 0 ? "" : $", policies [{string.Join("; ", Policies)}]");
}

/// <summary>A checkpointed runner's <see cref="CheckpointPolicy"/>: a snapshot every batch, or the tick
/// journal every batch with a snapshot every <paramref name="SnapshotEvery"/> batches (never, when null),
/// so a restore replays the journal after the last snapshot (or from tick 0).</summary>
internal sealed record RunnerPolicy(bool Journal, int? SnapshotEvery)
{
    public static RunnerPolicy Pick(Random r) => r.Next(3) switch
    {
        0 => new RunnerPolicy(false, null),
        1 => new RunnerPolicy(true, r.Next(1, 4)),
        _ => new RunnerPolicy(true, null),
    };

    public CheckpointPolicy ToPolicy() =>
        Journal ? new CheckpointPolicy { Journal = true, SnapshotEveryBatches = SnapshotEvery } : CheckpointPolicy.EveryBatch;

    public override string ToString() =>
        !Journal ? "snapshot every batch" : SnapshotEvery is { } n ? $"journal, snapshot every {n} batches" : "journal only";
}

/// <summary>The one compile refusal a checkpointed engine may meet.</summary>
internal static class CheckpointRefusal
{
    /// <summary>What the oracles count it as.</summary>
    public const string IntervalState = "checkpoint: INTERVAL in operator state (no Arrow mapping)";

    /// <summary>
    /// A program whose operator state holds an INTERVAL (a view or a key computed as ts − ts) does not
    /// compile with snapshot codecs: a stored INTERVAL has no Arrow mapping yet (docs/skipped.md, the
    /// INTERVAL entry's deferred follow-ons: Arrow <c>MonthDayNano</c>). It fails at compile, loudly,
    /// so a server with a checkpoint store refuses the pipeline rather than losing state. Only that
    /// refusal is recognised: any other exception from a compile with codecs is a divergence.
    /// </summary>
    public static bool IsIntervalState(Exception e) =>
        e is NotSupportedException && e.Message.StartsWith("no Arrow mapping for SQL type INTERVAL", StringComparison.Ordinal);
}

/// <summary>Synchronous waits on the persistence API, which is async throughout.</summary>
internal static class Sync
{
    public static T Wait<T>(ValueTask<T> task) => task.AsTask().GetAwaiter().GetResult();

    public static void Wait(ValueTask task) => task.AsTask().GetAwaiter().GetResult();
}

/// <summary>
/// The serial program, compiled with snapshot codecs, interrupted by <see cref="ChaosPlan.Serial"/>:
/// after each event's tick it checkpoints through a <see cref="SnapshotCheckpointStore"/>, then a
/// freshly compiled program restores from it and takes over.
/// </summary>
internal sealed class CheckpointedSerialEngine : IProgramEngine
{
    private readonly IReadOnlyList<string> _statements;
    private readonly HashSet<string> _views;
    private readonly IReadOnlyList<ChaosEvent> _events;
    private readonly InMemoryTableFileSystem _fs = new();
    private readonly SnapshotCheckpointStore _store;
    private readonly bool _skipRestore;
    private CompiledProgram _program;
    private int _tick;
    private int _next;

    public CheckpointedSerialEngine(IReadOnlyList<string> statements, HashSet<string> views, IReadOnlyList<ChaosEvent> events, bool skipRestore = false)
    {
        _store = new SnapshotCheckpointStore(_fs);
        _skipRestore = skipRestore;
        _statements = statements;
        _views = views;
        _events = events;
        _program = Compile();
    }

    public string Label => $"checkpointed serial program [{string.Join("; ", _events)}]";

    private CompiledProgram Compile() => SqlProgram.Compile(_statements, _views, ArrowSqlSnapshotCodecs.Instance);

    public bool HasTable(string table) => _program.Inputs.ContainsKey(table);

    public void Push(string table, IReadOnlyList<(object?[] Row, long Weight)> changes) => _program.Table(table).Push(changes);

    public void PushArrow(string table, Apache.Arrow.RecordBatch batch, long[] weights) =>
        DbspNet.Arrow.ArrowExtensions.PushArrow(_program.Table(table), batch, weights);

    public void Step()
    {
        _program.Step();
        var tick = _tick++;
        while (_next < _events.Count && _events[_next].At == tick)
        {
            var e = _events[_next++];
            var before = _program.Circuit.TickCount;
            using (StateLayout.Use(e.Runs))
            {
                Sync.Wait(_store.SaveAsync(_program.Circuit, [], default));
            }

            // A fresh process image: a new compile, nothing carried over but the store.
            _program = Compile();
            Executed++;
            if (_skipRestore)
            {
                continue;
            }

            var state = Sync.Wait(_store.TryRestoreAsync(_program.Circuit, default))
                ?? throw new InvalidOperationException("the checkpoint just written did not restore");
            if (state.Tick != before || _program.Circuit.TickCount != before)
            {
                throw new InvalidOperationException($"restored at tick {_program.Circuit.TickCount} (state {state.Tick}), checkpointed at {before}");
            }
        }
    }

    public SortedDictionary<string, long> View(string view) => Cells.Canonical(_program.Outputs[view].CurrentView);

    public SortedDictionary<string, long> Errors() => Cells.Canonical(_program.Outputs[ErrorView.Name].CurrentView);

    /// <summary>Events carried out so far.</summary>
    public int Executed { get; private set; }

    /// <summary>The store's file system (oracle self-tests: which layout a checkpoint wrote).</summary>
    internal InMemoryTableFileSystem FileSystem => _fs;

    public void Dispose()
    {
    }
}

/// <summary>
/// The parallel program, compiled with snapshot codecs, interrupted by <see cref="ChaosPlan.Parallel"/>:
/// after each event's tick all W workers checkpoint together; then either a fresh program at the same
/// W restores, or the store re-shards the checkpoint to W′ and a fresh program at W′ restores.
/// </summary>
internal sealed class CheckpointedParallelEngine : IProgramEngine
{
    private readonly IReadOnlyList<string> _statements;
    private readonly HashSet<string> _views;
    private readonly IReadOnlyList<ChaosEvent> _events;
    private readonly InMemoryTableFileSystem _fs = new();
    private readonly SnapshotCheckpointStore _store;
    private readonly bool _skipRestore;
    private readonly int _initialWorkers;
    private ParallelCompiledProgram _program;
    private int _tick;
    private int _next;

    private CheckpointedParallelEngine(
        IReadOnlyList<string> statements, HashSet<string> views, IReadOnlyList<ChaosEvent> events, ParallelCompiledProgram program, bool skipRestore)
    {
        _store = new SnapshotCheckpointStore(_fs);
        _skipRestore = skipRestore;
        _statements = statements;
        _views = views;
        _events = events;
        _program = program;
        _initialWorkers = program.Workers;
    }

    /// <summary>Null when the parallel compile refuses the program at any of the plan's worker counts.</summary>
    public static CheckpointedParallelEngine? TryCreate(
        IReadOnlyList<string> statements, HashSet<string> views, int workers, IReadOnlyList<ChaosEvent> events, bool skipRestore = false)
    {
        // Every W the plan moves to must compile too, or the reshard has nowhere to go.
        foreach (var w in events.Select(e => e.Workers).Distinct())
        {
            if (!TryCompile(statements, views, w, out var probe))
            {
                return null;
            }

            probe!.Dispose();
        }

        return TryCompile(statements, views, workers, out var p) ? new CheckpointedParallelEngine(statements, views, events, p!, skipRestore) : null;
    }

    private static bool TryCompile(IReadOnlyList<string> statements, HashSet<string> views, int workers, out ParallelCompiledProgram? program) =>
        SqlProgram.TryCompileParallel(statements, views, workers, out program, ArrowSqlSnapshotCodecs.Instance);

    public string Label => $"checkpointed parallel program W={_initialWorkers} [{string.Join("; ", _events)}]";

    public bool HasTable(string table) => _program.Inputs.ContainsKey(table);

    public void Push(string table, IReadOnlyList<(object?[] Row, long Weight)> changes) => _program.Table(table).Push(changes);

    public void PushArrow(string table, Apache.Arrow.RecordBatch batch, long[] weights) =>
        DbspNet.Arrow.ArrowExtensions.PushArrow(_program.Table(table), batch, weights);

    public void Step()
    {
        _program.Step();
        var tick = _tick++;
        while (_next < _events.Count && _events[_next].At == tick)
        {
            var e = _events[_next++];
            var before = _program.Circuit.TickCount;
            using (StateLayout.Use(e.Runs))
            {
                Sync.Wait(_store.SaveAsync(_program.Circuit, [], default));
            }

            var oldWorkers = _program.Workers;
            _program.Dispose();
            if (!TryCompile(_statements, _views, e.Workers, out var fresh))
            {
                throw new InvalidOperationException($"the parallel compile at W={e.Workers} refused a program it accepted before");
            }

            _program = fresh!;
            Executed++;
            if (_skipRestore)
            {
                continue;
            }

            // The rewrite writes in StateLayout's layout too, so it stays inside the event's scope.
            int? moved;
            using (StateLayout.Use(e.Runs))
            {
                moved = Sync.Wait(_store.ReshardAsync(_program, default));
            }

            if (moved != (e.Workers == oldWorkers ? null : oldWorkers))
            {
                throw new InvalidOperationException($"the reshard to W={e.Workers} reported {moved?.ToString(CultureInfo.InvariantCulture) ?? "nothing to move"} from W={oldWorkers}");
            }

            var state = Sync.Wait(_store.TryRestoreAsync(_program.Circuit, default))
                ?? throw new InvalidOperationException("the checkpoint just written did not restore");
            if (state.Tick != before || _program.Circuit.TickCount != before)
            {
                throw new InvalidOperationException($"restored at tick {_program.Circuit.TickCount} (state {state.Tick}), checkpointed at {before}");
            }
        }
    }

    public SortedDictionary<string, long> View(string view) => Cells.Canonical(_program.Outputs[view].CurrentView);

    public SortedDictionary<string, long> Errors() => Cells.Canonical(_program.Outputs[ErrorView.Name].CurrentView);

    /// <summary>Events carried out so far.</summary>
    public int Executed { get; private set; }

    /// <summary>The store's file system (oracle self-tests: which layout a checkpoint wrote).</summary>
    internal InMemoryTableFileSystem FileSystem => _fs;

    /// <summary>The current worker count (after any re-shard).</summary>
    public int Workers => _program.Workers;

    public void Dispose() => _program.Dispose();
}
