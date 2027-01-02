// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DbspNet.Connectors.Abstractions;
using DbspNet.Connectors.EngineeredWood;
using DbspNet.Core.Circuit;
using DbspNet.Core.Configuration;
using DbspNet.Persistence;
using DbspNet.Persistence.IO.Local;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Server;

/// <summary>
/// The DbspNet control engine — the analogue of Feldera's pipeline-manager. Deploy a
/// multi-view SQL program bound to Delta input/output tables, then drive it a batch at a
/// time: <see cref="Resume"/> starts ingesting all newly-available source versions in the
/// background (the batch timer starts here), and <see cref="WaitAsync"/> blocks until that
/// batch has drained and every output view has been truncate-written — the point the
/// benchmark stops the timer. Cursors persist across batches, so each resume picks up only
/// the versions appended since the last one.
/// </summary>
public sealed class DbspNetEngine
{
    // The process's DBSPNET_* settings (docs/settings.md), validated when the first engine is made:
    // a bad setting fails here, naming every problem, rather than inside an operator.
    private static DbspNetSettings Settings => DbspNetSettings.Current;

    // How output tables are written. Incremental (the default) truncates each table once and
    // then writes only each batch's net change, which is what a "truncate" binding means in
    // Feldera's Delta connector; DBSPNET_OUTPUT_MODE=truncate rewrites every view each batch.
    private static OutputMode OutputModeSetting => Settings.OutputTruncate ? OutputMode.Truncate : OutputMode.Incremental;

    // How every program is compiled, here and by `migrate` (MigrateCommand): the plan depends on them.
    internal const bool NumericStringCoercion = true;
    internal const NullCollation Nulls = NullCollation.Low;
    internal const SqlDialect Dialect = SqlDialect.Feldera;

    /// <summary>The views a deploy of <paramref name="spec"/> computes: the written ones and the stored ones.</summary>
    internal static HashSet<string> ComputedViews(ProgramSpec spec) =>
        spec.Outputs.Select(o => o.View)
            .Concat(spec.StoredViews ?? Array.Empty<string>())
            .ToHashSet(StringComparer.Ordinal);

    /// <summary>What a program is compiled with, from what was chosen for it.</summary>
    internal static CompileOptions Options(BroadcastJoins? broadcast, bool gatherPairs) => broadcast is null
        ? new CompileOptions { GatherSubqueryPairs = gatherPairs }
        : new CompileOptions
        {
            BroadcastMaxRows = broadcast.MaxRows,
            RelationRowCounts = broadcast.RowCounts,
            GatherSubqueryPairs = gatherPairs,
        };

    private readonly int _workers;
    private readonly ProgramClock _clock;
    private readonly CheckpointPolicy? _checkpointPolicy;
    private readonly long _broadcastMaxRows;
    private readonly IReadOnlyList<string> _broadcastViews;
    private readonly bool _gatherSubqueryPairs;
    private readonly bool _inputsBySize;

    /// <summary>The parallel program of the last deploy, if it runs parallel (tests inspect its circuit).</summary>
    internal ParallelCompiledProgram? DeployedParallel { get; private set; }
    private readonly object _gate = new();
    private readonly List<IInputConnector> _inputs = new();
    private readonly List<IOutputConnector> _outputs = new();
    private ProgramRunner? _runner;

    // The deployed runner's checkpoint store, for /stats' leftover markers (docs/design-memory-limits.md, D5).
    private SnapshotCheckpointStore? _checkpointStore;
    private Task<long>? _batch;
    private Task<long>? _recovery;
    private Task<long>? _checkpointing;
    private int _deploying; // deploys in progress, from their first look at the store to their publication or failure
    private long _resumedAtEpochS;

    /// <summary>Test hook: awaited by a recovery before it rebuilds the program, and by a deploy
    /// before it publishes its runner, so a test can hold either one in flight. Null in production.</summary>
    internal Func<string, Task>? PauseForTest { get; set; }
    private readonly Stopwatch _batchTimer = new();
    private BatchGcStats.Start _batchGcStart;

    /// <summary>An engine whose worker count comes from <c>DBSPNET_WORKERS</c> (default 1).</summary>
    public DbspNetEngine()
        : this(DbspNetSettings.Validate().Workers)
    {
    }

    /// <summary>An engine that runs programs across <paramref name="workers"/> replicas when
    /// they shard (see <see cref="DeployAsync"/>). A persistent deploy commits batches by
    /// <paramref name="checkpointPolicy"/>, or by <c>DBSPNET_CHECKPOINT_INTERVAL_SECS</c> when it is
    /// null. Small dimensions are broadcast in parallel joins up to <paramref name="broadcastMaxRows"/>
    /// rows, or <c>DBSPNET_BROADCAST_MAX_ROWS</c> when it is null (<see cref="BroadcastJoins"/>). Inputs
    /// are read smallest first unless <paramref name="inputsBySize"/> is false, or, when it is null,
    /// <c>DBSPNET_INPUT_ORDER</c> is <c>spec</c> (<see cref="InputOrder"/>). <paramref name="broadcastViews"/>
    /// (or <c>DBSPNET_BROADCAST_VIEWS</c> when null) names views to broadcast as small dimensions too.
    /// <paramref name="gatherSubqueryPairs"/> (or <c>DBSPNET_SUBQUERY_PAIRS=gather</c> when null) is <see cref="SubqueryPairs"/>.
    /// <paramref name="clock"/> is where <c>NOW()</c> comes from: by default the wall clock at
    /// <c>DBSPNET_CLOCK_RESOLUTION_USECS</c> (1 s when unset).</summary>
    public DbspNetEngine(int workers, CheckpointPolicy? checkpointPolicy = null, long? broadcastMaxRows = null, bool? inputsBySize = null,
        IReadOnlyList<string>? broadcastViews = null, ProgramClock? clock = null, bool? gatherSubqueryPairs = null)
    {
        var settings = DbspNetSettings.Validate();
        _clock = clock ?? new ProgramClock(TimeProvider.System, settings.ClockResolutionMicros);
        ArgumentOutOfRangeException.ThrowIfLessThan(workers, 1);
        ArgumentOutOfRangeException.ThrowIfNegative(broadcastMaxRows ?? 0);
        _workers = workers;
        _checkpointPolicy = checkpointPolicy;
        _broadcastMaxRows = broadcastMaxRows ?? settings.BroadcastMaxRows;
        _broadcastViews = broadcastViews ?? settings.BroadcastViews;
        _gatherSubqueryPairs = gatherSubqueryPairs ?? settings.GatherSubqueryPairs;
        _inputsBySize = inputsBySize ?? settings.InputsBySize;
    }

    /// <summary>Compile the program, wire its Delta connectors, and validate each source
    /// against its declared table schema. Idempotent-replace: a second deploy discards the
    /// prior program. Returns the compile time (excluded from measured batch duration).
    /// <para>
    /// When a snapshot directory is configured (<see cref="ProgramSpec.SnapshotDir"/> or
    /// <c>DBSPNET_SNAPSHOT_DIR</c>), the program is compiled with filesystem snapshot
    /// codecs and wired to a <see cref="SnapshotCheckpointStore"/>, so every batch ends
    /// durable and a redeploy resumes from the last checkpoint. Each batch commits a tick-journal
    /// entry and a full snapshot is taken every 60 s (<c>DBSPNET_CHECKPOINT_INTERVAL_SECS</c>; see
    /// <see cref="CheckpointPolicy.Parse"/>); a redeploy restores the last snapshot and replays the
    /// journal after it. Restore happens here, in deploy — outside the measured batch span, like
    /// the compile.
    /// </para>
    /// <para>
    /// With more than one worker (<c>DBSPNET_WORKERS</c>), the program is compiled
    /// data-parallel (<see cref="SqlProgram.TryCompileParallel"/>) and driven by the same
    /// runner. It falls back to the serial program, and logs why to stderr, when any view the
    /// outputs reach cannot be sharded. A persistent parallel deploy checkpoints all W workers
    /// as one commit (<see cref="ParallelSnapshot"/>).
    /// </para>
    /// <para>
    /// A snapshot written by a parallel program at another parallel worker count is re-sharded to
    /// the configured W before the restore (<see cref="ParallelReshard"/>), and logged. Between a
    /// serial and a parallel program a snapshot still pins the worker count, as in Feldera. Before
    /// the first snapshot the state is the tick journal alone, which replays at any worker count. When the snapshot directory already holds a checkpoint written with a
    /// different W, the deploy uses that W (and logs it) rather than the configured one.
    /// <see cref="DeployResult.Workers"/> and <see cref="DeployResult.SerialFallback"/> report
    /// what was chosen.
    /// </para></summary>
    public async Task<DeployResult> DeployAsync(ProgramSpec spec, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(spec);

        // A deploy reads the store, perhaps the one the running program writes, and publishes what it restored.
        // A checkpoint in between would delete what it reads, or leave it behind the store: they exclude each other.
        lock (_gate)
        {
            if (IsBusy() is { } busy)
            {
                throw new InvalidOperationException(busy);
            }

            _deploying++;
        }

        try
        {
            return await DeployCoreAsync(spec, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            lock (_gate)
            {
                _deploying--;
            }
        }
    }

    private async Task<DeployResult> DeployCoreAsync(ProgramSpec spec, CancellationToken cancellationToken)
    {
        var sw = Stopwatch.StartNew();

        var snapshotDir = spec.SnapshotDir is { Length: > 0 } d
            ? d
            : Settings.SnapshotDir;
        var persistent = !string.IsNullOrEmpty(snapshotDir);

        // Everything the program must COMPUTE: the written views plus any stored-but-unwritten
        // ones. A view missing from this set is dead-view-pruned along with its upstream chain,
        // so leaving StoredViews out silently deletes work the benchmark is measuring.
        var outputViews = ComputedViews(spec);
        // ivm-bench / Spark / DuckDB / Feldera all coerce numeric<->string comparisons,
        // and Feldera (Calcite) sorts NULLs low by default (last under DESC).
        // The snapshot codecs are registered at construction and touched only by
        // Save/Load — a persistent compile Steps identically to a non-persistent one.
        var checkpoint = persistent
            ? new SnapshotCheckpointStore(new LocalTableFileSystem(snapshotDir!))
            : null;

        // A2 (docs/design-durable-state.md §1c): each batch commits a small tick-journal entry, and
        // a full snapshot is taken every 60 s (Feldera's default checkpoint_interval_secs).
        // DBSPNET_CHECKPOINT_INTERVAL_SECS sets the interval, or "batch" for a snapshot per batch.
        var policy = persistent
            ? _checkpointPolicy ?? CheckpointPolicy.Parse(Settings.CheckpointInterval)
            : null;

        // A parallel snapshot at another parallel W is re-sharded to the configured W before the
        // restore (docs/design-durable-state.md §1d). Serial <-> parallel is not supported: the two
        // programs have different operators, so a snapshot from one pins the other.
        var workers = _workers;
        int? reshardFrom = null;
        if (checkpoint is not null
            && await checkpoint.RecordedWorkersAsync(cancellationToken).ConfigureAwait(false) is { } recorded
            && recorded != workers)
        {
            if (recorded > 1 && workers > 1)
            {
                reshardFrom = recorded;
            }
            else
            {
                Console.Error.WriteLine(
                    $"dbspnet: the checkpoint in {snapshotDir} was written with {recorded} worker(s); " +
                    $"running with {recorded}, not the configured {workers} (a snapshot cannot move between a " +
                    "serial and a parallel program)");
                workers = recorded;
            }
        }

        var snapshotCodecs = persistent ? ArrowSqlSnapshotCodecs.Instance : null;

        // Broadcast joins for small dimensions (BroadcastJoins): chosen from the inputs' sizes on a
        // fresh start, or the choice the checkpoint recorded on a restore.
        // Both choices below work from the inputs' sizes at deploy, read once.
        var rowCounts = _inputsBySize || (workers > 1 && _broadcastMaxRows > 0)
            ? await InputOrder.ReadRowCountsAsync(spec.Inputs.Select(i => (i.Table, i.Uri)), cancellationToken).ConfigureAwait(false)
            : new Dictionary<string, long>();
        var broadcast = workers > 1
            ? await BroadcastJoins.ChooseAsync(BroadcastJoins.WithHints(rowCounts, _broadcastViews), _broadcastMaxRows, checkpoint, cancellationToken)
                .ConfigureAwait(false)
            : null;
        if (broadcast is not null)
        {
            Console.Error.WriteLine(
                $"dbspnet: broadcast joins on dimensions of at most {broadcast.MaxRows} rows; relations that small: " +
                (broadcast.Small().Any() ? string.Join(", ", broadcast.Small().Select(kv => $"{kv.Key}={kv.Value}")) : "(none)"));
        }

        var gatherPairs = workers > 1
            && await SubqueryPairs.ChooseAsync(_gatherSubqueryPairs, checkpoint, cancellationToken).ConfigureAwait(false);
        var compileOptions = Options(broadcast, gatherPairs);
        ParallelCompiledProgram? parallel = null;
        string? fallback = null;
        if (workers > 1
            && !SqlProgram.TryCompileParallel(
                spec.Program, outputViews, workers, out parallel,
                snapshotCodecs: snapshotCodecs,
                options: compileOptions,
                numericStringCoercion: NumericStringCoercion, nullCollation: Nulls, dialect: Dialect))
        {
            var blockers = SqlProgram.ParallelBlockers(
                spec.Program, outputViews, numericStringCoercion: NumericStringCoercion, nullCollation: Nulls, dialect: Dialect);
            fallback = "views that do not shard: " + (blockers.Count == 0
                ? "(none reported)"
                : string.Join("; ", blockers.Select(b => b.View + " [" + string.Join(", ", b.Blockers) + "]")));
        }

        if (parallel is null)
        {
            // Serial: nothing is broadcast or gathered, so nothing for a restore to repeat.
            checkpoint?.ProgramMetadata.Remove(BroadcastJoins.MetadataKey);
            checkpoint?.ProgramMetadata.Remove(SubqueryPairs.MetadataKey);
        }

        if (fallback is not null)
        {
            Console.Error.WriteLine(
                $"dbspnet: {workers} workers requested but running the program SERIALLY — {fallback}");
        }

        var program = parallel is null
            ? SqlProgram.Compile(
                spec.Program, outputViews,
                snapshotCodecs: snapshotCodecs,
                numericStringCoercion: NumericStringCoercion, nullCollation: Nulls, dialect: Dialect)
            : null;

        // Smallest first (InputOrder): dimensions are loaded before the facts that join to them.
        var inputSpecs = _inputsBySize ? InputOrder.Order(spec.Inputs, i => i.Table, rowCounts) : spec.Inputs.ToList();
        if (_inputsBySize)
        {
            Console.Error.WriteLine(
                "dbspnet: reading inputs smallest first: " +
                string.Join(", ", inputSpecs.Select(i => rowCounts.TryGetValue(i.Table, out var n) ? $"{i.Table}={n}" : $"{i.Table}=?")));
        }

        var inputs = inputSpecs
            .Select(i => (IInputConnector)new DeltaInputConnector(i.Table, i.Uri))
            .ToList();
        var outputs = spec.Outputs
            .Select(o => (IOutputConnector)new DeltaOutputConnector(o.View, o.Uri, OutputModeSetting))
            .ToList();

        ProgramRunner runner;
        try
        {
            runner = parallel is not null
                ? await ProgramRunner.CreateAsync(parallel, inputs, outputs, checkpoint, policy, _clock, cancellationToken)
                    .ConfigureAwait(false)
                : await ProgramRunner.CreateAsync(program!, inputs, outputs, checkpoint, policy, _clock, cancellationToken)
                    .ConfigureAwait(false);
        }
        catch
        {
            parallel?.Dispose();
            throw;
        }

        if (reshardFrom is { } from && parallel is not null)
        {
            var rs = Stopwatch.StartNew();
            await checkpoint!.ReshardAsync(parallel, cancellationToken).ConfigureAwait(false);
            Console.Error.WriteLine(
                $"dbspnet: re-sharded the checkpoint in {snapshotDir} from {from} to {parallel.Workers} workers " +
                $"in {rs.Elapsed.TotalSeconds:F1} s");
        }

        long restoredTick;
        try
        {
            ThrowIfBusy();
            restoredTick = await runner.RestoreAsync(cancellationToken).ConfigureAwait(false);
            if (PauseForTest is { } pause)
            {
                await pause("deploy").ConfigureAwait(false);
            }
        }
        catch
        {
            parallel?.Dispose();
            throw;
        }

        ProgramRunner? previous;
        lock (_gate)
        {
            // A batch or a recovery that started while this deploy compiled still owns the current
            // runner: replacing it now would dispose the program under it.
            if (IsBusy() is { } busy)
            {
                parallel?.Dispose();
                throw new InvalidOperationException(busy);
            }

            previous = _runner;
            _runner = runner;
            _checkpointStore = checkpoint;
            DeployedParallel = parallel;
            _inputs.Clear();
            _inputs.AddRange(inputs);
            _outputs.Clear();
            _outputs.AddRange(outputs);
        }

        // A replaced parallel program owns W worker threads.
        previous?.ParallelProgram?.Dispose();

        sw.Stop();
        return new DeployResult(
            sw.Elapsed.TotalSeconds, inputs.Count, outputs.Count, persistent, restoredTick,
            runner.Workers, fallback,
            parallel is null ? 0 : broadcast?.MaxRows ?? 0,
            parallel is null ? null : broadcast?.Small().Select(kv => kv.Key).ToList(),
            inputs.Select(i => i.Name).ToList());
    }

    /// <summary>Start ingesting the current batch (all source versions available now) in
    /// the background; the batch timer starts. Returns the epoch second it started.</summary>
    public ResumeResult Resume()
    {
        lock (_gate)
        {
            var runner = _runner ?? throw new InvalidOperationException("deploy a program before resuming");
            if (_batch is { IsCompleted: false })
            {
                throw new InvalidOperationException("a batch is already running; wait for it first");
            }

            if (_recovery is { IsCompleted: false })
            {
                throw new InvalidOperationException("a recovery is running; wait for POST /recover to return");
            }

            ThrowIfCheckpointing();

            // Fail-stop (docs/design-robustness.md, Phase 3): after a failed step no batch runs until
            // POST /recover restores the last checkpoint.
            if (runner.Fault is { } fault)
            {
                throw DbspPoisonedException.After("The deployed program", fault);
            }

            _resumedAtEpochS = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
            _batchGcStart = BatchGcStats.Now();
            _batchTimer.Restart();
            _batch = Task.Run(() => runner.RunBatchAsync().AsTask());
            return new ResumeResult(_resumedAtEpochS);
        }
    }

    /// <summary>Block until the resumed batch has drained and its outputs are written;
    /// stop the timer and report the duration + per-output row counts.</summary>
    public async Task<WaitResult> WaitAsync(CancellationToken cancellationToken = default)
    {
        Task<long> batch;
        lock (_gate)
        {
            batch = _batch ?? throw new InvalidOperationException("resume a batch before waiting");
        }

        var ticks = await batch.WaitAsync(cancellationToken).ConfigureAwait(false);

        lock (_gate)
        {
            // A recovery started after the batch finished is rebuilding the runner the stats come from.
            if (_recovery is { IsCompleted: false })
            {
                throw new InvalidOperationException("a recovery is running; wait for POST /recover to return");
            }

            ThrowIfCheckpointing();
            _batchTimer.Stop();
            var gc = BatchGcStats.Since(_batchGcStart);
            Console.Error.WriteLine($"dbspnet: batch drained in {_batchTimer.Elapsed.TotalSeconds:F2} s; GC {gc}");
            return new WaitResult(_batchTimer.Elapsed.TotalSeconds, ticks, OutputStats(), gc);
        }
    }

    /// <summary>Dry-run: compile the whole program into one circuit (no connectors, no
    /// Delta) and report success or the first error. Lets the harness validate that the
    /// model DAG compiles before deploying — the analogue of Feldera's compile step.</summary>
    /// <summary>
    /// Recover after a failed batch: compile the deployed program again and restore it from the last
    /// checkpoint, replaying the journal (<see cref="ProgramRunner.RecoverAsync"/>), so the next
    /// <see cref="Resume"/> runs. Without a snapshot directory the program starts again from the
    /// sources' beginning. Not automatic: the host decides when to call it.
    /// </summary>
    public async Task<RecoverResult> RecoverAsync(CancellationToken cancellationToken = default)
    {
        ProgramRunner runner;
        lock (_gate)
        {
            runner = _runner ?? throw new InvalidOperationException("deploy a program before recovering");
            if (_batch is { IsCompleted: false } || _recovery is { IsCompleted: false })
            {
                throw new InvalidOperationException("a batch or a recovery is running; wait for it first");
            }

            ThrowIfCheckpointing();

            // The old program goes now: the recovery releases it before building the new one, and a
            // recovery that fails must not keep it reachable either.
            DeployedParallel = null;

            // Held while recovering, so no batch starts on the half-built program.
            _recovery = RecoverTask(runner, cancellationToken);
        }

        var sw = Stopwatch.StartNew();
        var tick = await _recovery.ConfigureAwait(false);
        return new RecoverResult(tick, sw.Elapsed.TotalSeconds);
    }

    private async Task<long> RecoverTask(ProgramRunner runner, CancellationToken cancellationToken)
    {
        if (PauseForTest is { } pause)
        {
            await pause("recover").ConfigureAwait(false);
        }

        var tick = await runner.RecoverAsync(cancellationToken).ConfigureAwait(false);

        // Published before the task completes: the gate treats a recovery as running until then, so
        // a second recovery, a batch or a deploy cannot start between the rebuild and its publication.
        lock (_gate)
        {
            DeployedParallel = runner.ParallelProgram;
        }

        Console.Error.WriteLine($"dbspnet: recovered to tick {tick}");
        return tick;
    }

    private void ThrowIfBusy()
    {
        lock (_gate)
        {
            if (IsBusy() is { } busy)
            {
                throw new InvalidOperationException(busy);
            }
        }
    }

    // Call under _gate. Why a deploy cannot replace the runner now, or null when it can.
    private string? IsBusy() =>
        _batch is { IsCompleted: false } ? "a batch is running; wait for it before deploying"
        : _recovery is { IsCompleted: false } ? "a recovery is running; wait for POST /recover to return before deploying"
        : _checkpointing is { IsCompleted: false } ? Checkpointing
        : null;

    private const string Checkpointing = "a checkpoint is running; wait for POST /checkpoint to return";

    // Call under _gate.
    private void ThrowIfCheckpointing()
    {
        if (_checkpointing is { IsCompleted: false })
        {
            throw new InvalidOperationException(Checkpointing);
        }
    }

    /// <summary>
    /// Take a checkpoint now, between batches: what to do before stopping a server whose state the next
    /// release will migrate (docs/persistence.md, "Migrating to the next release"), since the checkpoint
    /// interval usually leaves batches in the journal alone. Returns once it is committed, the journal it
    /// covers is dropped and older snapshots are pruned, so the process can be stopped. Nothing is written
    /// when no batch ran since the last checkpoint.
    /// </summary>
    public async Task<CheckpointResult> CheckpointAsync(CancellationToken cancellationToken = default)
    {
        var sw = Stopwatch.StartNew();
        Task<long> checkpoint;
        lock (_gate)
        {
            var runner = _runner ?? throw new InvalidOperationException("deploy a program before checkpointing");
            var store = _checkpointStore ?? throw new InvalidOperationException(
                "the deployed program has no snapshot directory, so there is nowhere to write a checkpoint");
            if (_batch is { IsCompleted: false } || _recovery is { IsCompleted: false })
            {
                throw new InvalidOperationException("a batch or a recovery is running; wait for it first");
            }

            ThrowIfCheckpointing();
            if (_deploying > 0)
            {
                throw new InvalidOperationException("a deploy is running; wait for POST /deploy to return");
            }

            // The caller giving up does not cancel it: a half-done checkpoint helps nobody.
            _checkpointing = checkpoint = Task.Run(() => CheckpointTask(runner, store), CancellationToken.None);
        }

        var tick = await checkpoint.WaitAsync(cancellationToken).ConfigureAwait(false);
        return new CheckpointResult(tick, sw.Elapsed.TotalSeconds);
    }

    private async Task<long> CheckpointTask(ProgramRunner runner, SnapshotCheckpointStore store)
    {
        if (PauseForTest is { } pause)
        {
            await pause("checkpoint").ConfigureAwait(false);
        }

        await runner.CheckpointAsync().ConfigureAwait(false);
        await store.FinishCleanupAsync().ConfigureAwait(false);
        return runner.TickCount;
    }

    public static CompileResult Compile(CompileSpec spec)
    {
        ArgumentNullException.ThrowIfNull(spec);
        try
        {
            var program = SqlProgram.Compile(
                spec.Program, spec.Outputs.ToHashSet(StringComparer.Ordinal),
                numericStringCoercion: NumericStringCoercion, nullCollation: Nulls, dialect: Dialect);
            return new CompileResult(true, program.Outputs.Count, null);
        }
        catch (Exception ex)
        {
            return new CompileResult(false, 0, ex.Message);
        }
    }

    /// <summary>Operators <see cref="GetStats"/> lists by resident bytes.</summary>
    internal const int StatsTopOperators = 10;

    /// <summary>Point-in-time stats — for polling / observability.</summary>
    public EngineStats GetStats()
    {
        lock (_gate)
        {
            var fault = _runner?.Fault;

            // Nothing is read from a poisoned program, or one a recovery is still building.
            var readable = fault is null && _recovery is not { IsCompleted: false };

            // Nor are views and operators read while a batch changes them or a checkpoint reads them.
            var batchRunning = _batch is { IsCompleted: false };
            var busy = batchRunning || _checkpointing is { IsCompleted: false };
            return new EngineStats(
                Deployed: _runner is not null,
                BatchRunning: batchRunning,
                TickCount: readable ? _runner?.TickCount ?? 0 : 0,

                // Not during a batch: a parallel output's first count runs a job on the workers, which
                // are stepping (or hung, which /stats is how to see).
                Outputs: readable && !busy ? OutputStats() : [],
                Poisoned: fault is not null,
                Fault: fault?.Message,

                // Read during a batch too: a step that hangs shows where (a serial one is never failed
                // for it; docs/design-robustness.md, Phase 3, "Hang detection").
                Progress: _recovery is not { IsCompleted: false } ? _runner?.Progress : null,
                AbandonedWorkers: ParallelCircuit.AbandonedWorkers,

                // Counters, safe to read during a batch; not from a program a recovery is building.
                IngestErrors: _recovery is not { IsCompleted: false }
                    ? _runner?.IngestErrorStats().Select(s => new TableIngestStat(s.Table, s.IngestErrors, s.LateRows, s.LastError)).ToList()
                    : null,

                // The largest operators by resident bytes (docs/design-memory-limits.md, D4): between batches
                // only, as the outputs, since the estimate reads the state the step changes.
                Memory: readable && !busy ? _runner?.OperatorMemory().Take(StatsTopOperators).ToList() : null,

                // D2's startup check (an explicit heap limit above 85% of the cgroup's), and D5's markers left
                // by a process that ended during a checkpoint or restore, as the deployed store's restores found them.
                MemoryLimitWarning: DbspNet.Core.Configuration.CgroupMemory.StartupWarning,
                LeftoverMarkers: _checkpointStore?.LeftoverMarkers ?? 0,
                LastLeftoverMarker: _checkpointStore?.LastLeftoverMarker);
        }
    }

    private List<OutputStat> OutputStats() =>
        _runner?.ViewRowCounts().Select(kv => new OutputStat(kv.Key, kv.Value)).ToList()
            ?? new List<OutputStat>();
}
