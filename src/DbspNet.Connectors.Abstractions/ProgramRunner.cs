// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using System.Globalization;
using System.Text;
using DbspNet.Arrow;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Persistence;
using DbspNet.Sql.Compiler;

namespace DbspNet.Connectors.Abstractions;

/// <summary>
/// Drives a whole <see cref="CompiledProgram"/> (a DAG of views maintained as one
/// circuit) — or its data-parallel counterpart, a <see cref="ParallelCompiledProgram"/>
/// (the same DAG replicated across W workers, inputs sharded, outputs gathered) — from N
/// input connectors (one per source table, matched by
/// <see cref="IInputConnector.Name"/>) to M output connectors (one per output view,
/// matched by <see cref="IOutputConnector.ViewName"/>). Table schemas are <b>declared</b>
/// by the program (from <c>CREATE TABLE</c>), so each input connector validates its Delta
/// source against the declared schema. Output is per-batch: drain all currently available
/// source versions, then write each output once — its full contents
/// (<see cref="OutputMode.Truncate"/>), its net change (<see cref="OutputMode.Incremental"/>), or
/// its change rows (<see cref="OutputMode.Changelog"/>, exactly-once across a crash: each batch is
/// journaled before it is written, and a restore writes again only the batches a sink does not
/// hold). See <c>docs/design-connectors.md</c>, "Exactly-once".
/// <para>
/// The two program kinds differ only behind <see cref="RunnerProgram"/> (ingest, step,
/// output reads); the batch loop, incremental-output bookkeeping and profile are shared.
/// Either kind checkpoints: a serial program through an <see cref="ICheckpointStore"/>, a parallel
/// one through an <see cref="IParallelCheckpointStore"/>, which commits all W workers together.
/// </para>
/// </summary>
public sealed class ProgramRunner
{
    // Opt-in phase/operator profiling for localizing a batch's wall-clock (set
    // DBSPNET_PROFILE=1). Zero cost and no path change when off.
    /// <summary>The engine's build as the SDK stamped it: version and, when built from a git clone, commit.</summary>
    internal static string EngineBuild { get; } =
        typeof(ProgramRunner).Assembly
            .GetCustomAttributes(typeof(System.Reflection.AssemblyInformationalVersionAttribute), false)
            .OfType<System.Reflection.AssemblyInformationalVersionAttribute>()
            .FirstOrDefault()?.InformationalVersion ?? "unknown";

    private static readonly bool ProfileEnabled =
        DbspNet.Core.Configuration.DbspNetSettings.Current.Profile;

    private RunnerProgram _program;
    private readonly List<InputBinding> _inputs;
    private readonly List<(IOutputConnector Connector, RunnerOutput Output)> _outputs;

    // Incremental-mode outputs: each one's net change since its last write, summed over the
    // ticks in between, and whether it has been written in this process (the first write
    // carries the whole view, onto a sink the connector truncates).
    private readonly Dictionary<IOutputConnector, IncrementalOutput> _incremental = new(ReferenceEqualityComparer.Instance);

    private sealed class IncrementalOutput
    {
        public ZSetBuilder<StructuralRow, Z64> Pending { get; set; } = new();

        public bool Written { get; set; }

        /// <summary>Changes taken from <see cref="Pending"/> for a write that failed before the sink was
        /// called: the sink never saw them, so the retry sends them, merged with what came since.</summary>
        public List<ZSet<StructuralRow, Z64>> Unsent { get; } = [];

        /// <summary>Whether the current write has called the sink: a failure after that leaves the sink unknown.</summary>
        public bool Handed { get; set; }

        /// <summary>Whether the sink took the current write and committed it: a failure after that (the runner's own
        /// bookkeeping) leaves a sink that holds the write and counts it done, so it is reset before the retry.</summary>
        public bool Committed { get; set; }
    }

    // Changelog-mode outputs (docs/design-connectors.md, "Exactly-once"): each one's change since its
    // last write, summed over the ticks in between, and the last batch id its sink holds. A tick at
    // or before that id is already in the sink, so its change is not collected again.
    private readonly Dictionary<IOutputConnector, ChangelogOutput> _changelog = new(ReferenceEqualityComparer.Instance);

    private sealed class ChangelogOutput
    {
        public ZSetBuilder<StructuralRow, Z64> Pending { get; set; } = new();

        /// <summary>Whether <see cref="Pending"/> has taken any change since the last write.</summary>
        public bool HasPending { get; set; }

        /// <summary>The last batch id the sink holds (0: none), once resumed.</summary>
        public long Committed { get; set; }

        /// <summary>Batches a restore replayed that the sink does not hold, each with the id it was
        /// first written under, to write in order before anything newer.</summary>
        public Queue<(long BatchId, ZSet<StructuralRow, Z64> Changes)> Replayed { get; } = new();

        public bool Resumed { get; set; }
    }
    // An ICheckpointStore (serial) or IParallelCheckpointStore (parallel); RunnerProgram dispatches.
    private readonly object? _checkpoint;

    // Engine tick of the last checkpoint written or restored; -1 = none. Source cursors only
    // advance together with a tick (DrainAsync), so an unchanged tick means nothing to save.
    private long _checkpointedTick = -1;

    // A2 (docs/design-durable-state.md §1c): when the policy journals, each batch's ticks are
    // appended to the store's tick journal and a snapshot is taken only when the policy says so.
    // The journal is replayed on restore whenever the store has one, whatever the policy.
    private readonly CheckpointPolicy _policy;
    private readonly TickJournal? _journal;
    private readonly List<JournalTick> _pendingTicks = [];
    private int _batchesSinceSnapshot;

    // Whether each batch's ticks go to the journal: when the policy says so, and always with a
    // Changelog output, whose exactly-once rests on the journal being written before the output.
    private bool Journaling => _checkpoint is not null && (_policy.Journal || _changelog.Count > 0);
    private readonly Stopwatch _sinceSnapshot = new();
    private readonly BatchProfile? _profile = ProfileEnabled ? new BatchProfile() : null;

    // The logical clock's source; read only when the program has a NOW() temporal filter.
    private readonly ProgramClock _clock;

    private ProgramRunner(
        RunnerProgram program,
        CompiledProgram? serial,
        ParallelCompiledProgram? parallel,
        List<InputBinding> inputs,
        List<(IOutputConnector, RunnerOutput)> outputs,
        object? checkpoint,
        CheckpointPolicy? policy,
        ProgramClock? clock)
    {
        _program = program;
        _clock = clock ?? ProgramClock.Default;
        Program = serial;
        ParallelProgram = parallel;
        _inputs = inputs;
        _outputs = outputs;
        foreach (var (connector, _) in outputs)
        {
            if (connector.Mode == OutputMode.Incremental)
            {
                _incremental[connector] = new IncrementalOutput();
            }
            else if (connector.Mode == OutputMode.Changelog)
            {
                _changelog[connector] = new ChangelogOutput();
            }
        }
        _checkpoint = checkpoint;
        _policy = policy ?? CheckpointPolicy.EveryBatch;
        _journal = (checkpoint as ICheckpointJournalStore)?.Journal;
        if (checkpoint is not null && _policy.Journal && _journal is null)
        {
            throw new ArgumentException("the checkpoint policy journals every batch, but the checkpoint store keeps no journal", nameof(policy));
        }

        if (checkpoint is not null && _changelog.Count > 0 && _journal is null)
        {
            throw new ArgumentException(
                "a Changelog output needs the checkpoint store's tick journal: each batch is journaled before it is written, so a restart knows which changes the sink holds",
                nameof(checkpoint));
        }

        // The ingest-error policy rides in every checkpoint, and a restore under another is refused:
        // replaying the journal would quarantine (or reject) different rows (docs/design-data-errors.md).
        if (checkpoint is SnapshotCheckpointStore store)
        {
            store.ProgramMetadata[SnapshotCheckpointStore.IngestErrorsMetadataKey] =
                IngestErrorPolicyMode.Name(program.IngestErrors.Policy);
        }

        _errorLog.Attach(program.IngestErrors);
        _sinceSnapshot.Start();
    }

    // Each ingest error, logged at a rate limit (as Feldera does).
    private readonly IngestErrorLog _errorLog = new(line => IngestErrorWriter(line));

    /// <summary>Where the runner's ingest-error log lines go: standard error. Tests capture them.</summary>
    internal static Action<string> IngestErrorWriter { get; set; } = line => Console.Error.WriteLine(line);

    /// <summary>Each source table's ingest errors (row errors plus rejected batches), its late rows,
    /// and its last error message, since the program was compiled or recovered.</summary>
    public IReadOnlyList<IngestErrorStat> IngestErrorStats() => _program.IngestErrors.Stats();

    /// <summary>When each batch is made durable; <see cref="CheckpointPolicy.EveryBatch"/> unless
    /// the runner was created with another policy.</summary>
    public CheckpointPolicy Policy => _policy;

    /// <summary>The serial program this runner drives, or <c>null</c> when it drives a
    /// <see cref="ParallelProgram"/>.</summary>
    public CompiledProgram? Program { get; private set; }

    /// <summary>The data-parallel program this runner drives, or <c>null</c> when it
    /// drives a serial <see cref="Program"/>.</summary>
    public ParallelCompiledProgram? ParallelProgram { get; private set; }

    /// <summary>Where the runner takes <c>NOW()</c> from; see <see cref="ProgramClock"/>.</summary>
    public ProgramClock Clock => _clock;

    /// <summary>The worker count W (1 for a serial program).</summary>
    public int Workers => ParallelProgram?.Workers ?? 1;

    /// <summary>Engine ticks completed so far.</summary>
    public long TickCount => _program.TickCount;

    /// <summary>Where the program's step is now, worker by worker (one entry for a serial program): the
    /// operator each worker steps, the rendezvous it waits at, and for how long (docs/design-robustness.md,
    /// Phase 3, "Hang detection"). Safe to read from any thread, during a step too.</summary>
    public IReadOnlyList<DbspNet.Core.Circuit.WorkerPosition> Progress =>
        ParallelProgram is { } parallel ? parallel.Circuit.Progress
        : Program is { } serial ? [serial.Circuit.Position]
        : [];

    /// <summary>Every output view the program materialises — including views computed but
    /// bound to no connector — with its current distinct-row count.</summary>
    public IEnumerable<KeyValuePair<string, long>> ViewRowCounts() => _program.ViewRowCounts();

    /// <summary>True when this runner was wired with a checkpoint store, so each
    /// <see cref="RunBatchAsync"/> ends with a durable state snapshot.</summary>
    public bool HasCheckpoint => _checkpoint is not null;

    // Fail-stop (docs/design-robustness.md, Phase 3): the exception that left the program partly
    // stepped (a step, a push of a version, a restore or its replay); null while healthy.
    private Exception? _fault;

    /// <summary>The failure that poisoned this runner, or null. A poisoned runner refuses every
    /// batch, write, commit and checkpoint with <see cref="DbspPoisonedException"/> until
    /// <see cref="RecoverAsync"/> succeeds.</summary>
    public Exception? Fault => _fault;

    /// <summary>True when a step (or a restore) failed and <see cref="RecoverAsync"/> has not yet
    /// succeeded since.</summary>
    public bool Poisoned => _fault is not null;

    private void ThrowIfPoisoned()
    {
        if (_fault is { } fault)
        {
            throw DbspPoisonedException.After("The runner", fault);
        }
    }

    private void Poison(Exception e) => _fault ??= e;

    // docs/design-memory-limits.md, D1: an out-of-memory the circuit did not map itself (an ingest push,
    // the runner's own work around a step, checkpoint or restore) becomes the budget error, which poisons
    // the program; either way the runner is poisoned with what it returns.
    private Exception PoisonWith(Exception e, DbspNet.Core.Circuit.MemoryBudgetPhase phase)
    {
        var fault = e;
        if (DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e) is { } oom)
        {
            try
            {
                fault = _program.BudgetExceeded(phase, oom) ?? e;
            }
#pragma warning disable CA1031 // the original stays the fault if the report cannot be built
            catch (Exception)
#pragma warning restore CA1031
            {
            }
        }

        Poison(fault);
        return fault;
    }

    /// <summary>
    /// The stateful operators' resident-bytes estimates, largest first (docs/design-memory-limits.md, D4):
    /// summed over a parallel program's workers, from counts, never a heap walk. Read between batches.
    /// </summary>
    public IReadOnlyList<DbspNet.Core.Circuit.OperatorMemory> OperatorMemory() => _program.CollectMemory();

    /// <summary>
    /// Wire connectors to a compiled program: validate each input source against the
    /// program's declared table schema, and bind each output connector to its view's
    /// schema. Every input connector's <see cref="IInputConnector.Name"/> must name a
    /// program source table; every output connector's <see cref="IOutputConnector.ViewName"/>
    /// must name a program output view.
    /// <para>
    /// Pass <paramref name="checkpoint"/> to make each batch durable: the runner
    /// snapshots engine state + every source's committed cursor at the end of each
    /// <see cref="RunBatchAsync"/> (batch granularity — the natural commit point for
    /// this runner, whose whole contract is "drain, then write every output once"),
    /// and <see cref="RestoreAsync"/> resumes from it. The program must have been
    /// compiled with snapshot codecs
    /// (<c>SqlProgram.Compile(..., snapshotCodecs: ArrowSqlSnapshotCodecs.Instance)</c>)
    /// or the snapshot will hold no operator state.
    /// </para>
    /// </summary>
    public static async ValueTask<ProgramRunner> CreateAsync(
        CompiledProgram program,
        IReadOnlyList<IInputConnector> inputs,
        IReadOnlyList<IOutputConnector> outputs,
        ICheckpointStore? checkpoint = null,
        CheckpointPolicy? policy = null,
        ProgramClock? clock = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(program);
        var runnerProgram = RunnerProgram.Of(program);
        var (ins, outs) = await BindAsync(runnerProgram, inputs, outputs, cancellationToken).ConfigureAwait(false);
        return new ProgramRunner(runnerProgram, program, null, ins, outs, checkpoint, policy, clock);
    }

    /// <summary>
    /// Wire connectors to a data-parallel program: the same binding and validation as the
    /// serial overload, with each source's versions pushed into a sharded input (split
    /// across the replicas by whole-row hash) and each output read as the gathered
    /// (replica-summed) view and per-tick delta. Batch semantics and output modes are
    /// identical to the serial runner. With <paramref name="checkpoint"/>, each batch ends with
    /// one checkpoint of all W workers and the cursors, committed together; the program must
    /// have been compiled with snapshot codecs, and a restore needs the same W.
    /// </summary>
    public static async ValueTask<ProgramRunner> CreateAsync(
        ParallelCompiledProgram program,
        IReadOnlyList<IInputConnector> inputs,
        IReadOnlyList<IOutputConnector> outputs,
        IParallelCheckpointStore? checkpoint = null,
        CheckpointPolicy? policy = null,
        ProgramClock? clock = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(program);
        var runnerProgram = RunnerProgram.Of(program);
        var (ins, outs) = await BindAsync(runnerProgram, inputs, outputs, cancellationToken).ConfigureAwait(false);
        return new ProgramRunner(runnerProgram, null, program, ins, outs, checkpoint, policy, clock);
    }

    private static async ValueTask<(List<InputBinding>, List<(IOutputConnector, RunnerOutput)>)> BindAsync(
        RunnerProgram program,
        IReadOnlyList<IInputConnector> inputs,
        IReadOnlyList<IOutputConnector> outputs,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(inputs);
        ArgumentNullException.ThrowIfNull(outputs);

        var inputBindings = new List<InputBinding>(inputs.Count);
        foreach (var connector in inputs)
        {
            if (!program.TryGetInput(connector.Name, out var tableInput))
            {
                throw new ArgumentException(
                    $"input connector '{connector.Name}' does not match any program source table");
            }

            // Declared schema wins — validate/bind the source onto it.
            await connector.ResolveSchemaAsync(tableInput.Schema, cancellationToken).ConfigureAwait(false);
            inputBindings.Add(new InputBinding(connector, tableInput, connector.InitialOffset));
        }

        var outputBindings = new List<(IOutputConnector, RunnerOutput)>(outputs.Count);
        foreach (var connector in outputs)
        {
            if (!program.TryGetOutput(connector.ViewName, out var programOutput))
            {
                throw new ArgumentException(
                    $"output connector '{connector.ViewName}' does not match any program output view");
            }

            await connector.BindSchemaAsync(programOutput.Schema, cancellationToken).ConfigureAwait(false);
            outputBindings.Add((connector, programOutput));
        }

        return (inputBindings, outputBindings);
    }

    /// <summary>
    /// Restore engine state and every source's committed cursor from the last
    /// checkpoint, if any. Call once after <see cref="CreateAsync"/> (before the
    /// first <see cref="RunBatchAsync"/>) to resume a prior run; a no-op when no
    /// checkpoint store is wired or none has been written yet. Returns the engine
    /// tick restored to (0 for a fresh start).
    /// </summary>
    public async ValueTask<long> RestoreAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfPoisoned();
        try
        {
            return await RestoreCoreAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            // A restore that failed part-way has loaded some operators and replayed some ticks.
            if (PoisonWith(e, DbspNet.Core.Circuit.MemoryBudgetPhase.Restore) is var fault && !ReferenceEquals(fault, e))
            {
                throw fault;
            }

            throw;
        }
    }

    private async ValueTask<long> RestoreCoreAsync(CancellationToken cancellationToken)
    {
        if (_checkpoint is null)
        {
            return _program.TickCount;
        }

        var state = await _program.TryRestoreCheckpointAsync(_checkpoint, cancellationToken).ConfigureAwait(false);
        if (state is not null)
        {
            foreach (var sc in state.Offsets)
            {
                var b = Binding(sc.SourceName, "checkpoint");
                b.Cursor = b.Connector.ParseOffset(sc.Offset);
            }

            _checkpointedTick = state.Tick;
        }

        // Replay the journal after the snapshot — or after tick 0 and the sources' initial
        // offsets when there is no snapshot: the empty circuit is a valid base.
        var journaled = _journal is null
            ? []
            : await _journal.ReadAfterAsync(state?.Tick ?? 0, cancellationToken).ConfigureAwait(false);

        // Before the replay: a changelog sink says which batches it holds, and the replay collects
        // the change of every later tick for it. With neither a snapshot nor a journal the run
        // starts from nothing, and the sink drops what an earlier run wrote.
        await ResumeChangelogsAsync(fresh: state is null && journaled.Count == 0, cancellationToken).ConfigureAwait(false);
        var batchEnds = _journal is null || _changelog.Count == 0
            ? []
            : await _journal.BatchEndsAfterAsync(state?.Tick ?? 0, cancellationToken).ConfigureAwait(false);
        await ReplayAsync(journaled, [.. batchEnds], cancellationToken).ConfigureAwait(false);

        // A sink may be behind what was restored, if the process ended during a write. That holds up no checkpoint:
        // the first batch after a restore writes every ordinary output whole, whatever was checkpointed before it,
        // and a changelog sink has said which batches it lacks (CheckpointAsync waits for those).

        _batchesSinceSnapshot = 0;
        _sinceSnapshot.Restart();
        return _program.TickCount;
    }

    /// <summary>
    /// Fail-stop recovery (docs/design-robustness.md, Phase 3): throw the program away and start
    /// again from the last checkpoint, as a restarted process would. The program is compiled again
    /// from its SQL into fresh state (a parallel program's old workers are stopped first), its
    /// inputs and outputs are bound to the new one, the runner forgets the batch in progress
    /// (cursors, journal ticks not yet appended, pending output changes), each output connector is
    /// reset (<see cref="IOutputConnector.ResetAsync"/>: an Incremental sink is rewritten whole by
    /// its next write), and then <see cref="RestoreAsync"/>'s path runs: the snapshot, the journal's
    /// ticks after it, and each changelog sink asked which batches it holds. Without a checkpoint
    /// store the runner starts from the sources' initial offsets.
    /// <para>
    /// Call it after a step threw (<see cref="Poisoned"/>), or at any time to start over. If it
    /// throws, the runner is poisoned and it may be called again. <see cref="Program"/> and
    /// <see cref="ParallelProgram"/> name the new program afterwards. Returns the tick restored to.
    /// </para>
    /// </summary>
    /// <exception cref="NotSupportedException">The program was compiled from plans rather than
    /// with <c>SqlProgram</c>, so it cannot be compiled again: create a new runner.</exception>
    public async ValueTask<long> RecoverAsync(CancellationToken cancellationToken = default)
    {
        var rebuild = _program.Rebuilder ?? throw new NotSupportedException(
            "this program was not compiled with SqlProgram, so RecoverAsync cannot compile it again: create a new runner over a new program");
        try
        {
            // The old program first: its state (and a parallel program's workers) is released
            // before the new one is built, so a recovery does not hold two copies.
            _program.Dispose();
            _errorLog.Detach(_program.IngestErrors);
            _program = rebuild();
            _errorLog.Attach(_program.IngestErrors);
            Program = _program.SerialProgram;
            ParallelProgram = _program.ParallelProgram;
            foreach (var b in _inputs)
            {
                if (!_program.TryGetInput(b.Connector.Name, out var input))
                {
                    throw new InvalidOperationException($"the recompiled program has no source table '{b.Connector.Name}'");
                }

                b.TableInput = input;
                b.Cursor = b.Connector.InitialOffset;
            }

            for (var i = 0; i < _outputs.Count; i++)
            {
                var connector = _outputs[i].Connector;
                if (!_program.TryGetOutput(connector.ViewName, out var output))
                {
                    throw new InvalidOperationException($"the recompiled program has no output view '{connector.ViewName}'");
                }

                _outputs[i] = (connector, output);
                await connector.ResetAsync(cancellationToken).ConfigureAwait(false);
            }

            foreach (var connector in _incremental.Keys.ToList())
            {
                _incremental[connector] = new IncrementalOutput();
            }

            foreach (var connector in _changelog.Keys.ToList())
            {
                _changelog[connector] = new ChangelogOutput();
            }

            _pendingTicks.Clear();
            _checkpointedTick = -1;
            _batchesSinceSnapshot = 0;
            _outputsBehind = false;
            _fault = null;
            return await RestoreCoreAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            _fault = null;
            if (PoisonWith(e, DbspNet.Core.Circuit.MemoryBudgetPhase.Restore) is var fault && !ReferenceEquals(fault, e))
            {
                throw fault;
            }

            throw;
        }
    }

    private InputBinding Binding(string source, string what) =>
        _inputs.FirstOrDefault(x => string.Equals(x.Connector.Name, source, StringComparison.Ordinal))
        ?? throw new InvalidDataException($"{what} names unknown source '{source}'");

    // Re-run the journaled ticks exactly: each one reads the next version of the source it read
    // the first time, which must end at the journaled offset, and must land on the same tick.
    // Replayed ticks feed no view output (after a restart each such output's first write is its
    // whole view); a changelog output collects the change of each tick its sink does not hold.
    // A changelog's replayed change is cut where the journal's batches end, so each batch is written
    // again under the id it first had: the same rows, not a merge of two batches.
    private async ValueTask ReplayAsync(IReadOnlyList<JournalTick> ticks, HashSet<long> batchEnds, CancellationToken cancellationToken)
    {
        foreach (var t in ticks)
        {
            // The clock the tick first ran at: replaying it makes a NOW() view's ticks exact.
            if (t.Clock is { } clock && clock != _program.LogicalTime)
            {
                _program.AdvanceClock(clock);
            }

            if (t.Source is null)
            {
                // A clock-only tick: no source was read.
                _program.Step();
                if (_program.TickCount != t.Tick)
                {
                    throw new InvalidDataException(
                        $"replay reached tick {_program.TickCount} where the journal recorded tick {t.Tick}");
                }

                AccumulateChangelogs();
                CutReplayedBatch(batchEnds);
                continue;
            }

            var b = Binding(t.Source, "the tick journal");
            var batch = await b.Connector.NextAsync(b.Cursor, cancellationToken).ConfigureAwait(false)
                ?? throw new InvalidDataException(
                    $"source '{t.Source}' has no version after {b.Cursor.Serialize()}, but the journal records tick {t.Tick} reading one");
            var offset = batch.Offset.Serialize();
            if (!string.Equals(offset, t.Offset, StringComparison.Ordinal))
            {
                throw new InvalidDataException(
                    $"replaying tick {t.Tick}: source '{t.Source}' returned a version ending at {offset}, but the journal recorded {t.Offset}");
            }

            var source = new IngestSource(b.Connector.Name, offset);
            b.TableInput.Source = source;
            try
            {
                await foreach (var vb in batch.Content.WithCancellation(cancellationToken).ConfigureAwait(false))
                {
                    b.TableInput.PushArrow(vb);
                    source.RowBase += vb.Batch.Length;
                }
            }
            catch (InputContractException e)
            {
                // The tick was taken; only a policy other than the one it ran under rejects it now.
                throw new InvalidDataException(
                    $"replaying tick {t.Tick}: source '{t.Source}' at {offset} is now rejected ({e.Message}); "
                    + $"this program runs under DBSPNET_INGEST_ERRORS={IngestErrorPolicyMode.Name(_program.IngestErrors.Policy)}, "
                    + "and a journal must be replayed under the policy it was written under",
                    e);
            }
            finally
            {
                b.TableInput.Source = null;
            }

            _program.Step();
            if (_program.TickCount != t.Tick)
            {
                throw new InvalidDataException(
                    $"replay reached tick {_program.TickCount} where the journal recorded tick {t.Tick}");
            }

            b.Cursor = batch.Offset;
            AccumulateChangelogs();
            CutReplayedBatch(batchEnds);
        }
    }

    private void CutReplayedBatch(HashSet<long> batchEnds)
    {
        var tick = _program.TickCount;
        if (!batchEnds.Contains(tick))
        {
            return;
        }

        foreach (var changelog in _changelog.Values)
        {
            if (changelog.HasPending)
            {
                changelog.Replayed.Enqueue((tick, changelog.Pending.Build()));
                changelog.Pending = new ZSetBuilder<StructuralRow, Z64>();
                changelog.HasPending = false;
            }
        }
    }

    // Once per process, before a changelog output's first write: ask its sink which batches it holds.
    private async ValueTask ResumeChangelogsAsync(bool fresh, CancellationToken cancellationToken)
    {
        foreach (var (connector, changelog) in _changelog)
        {
            if (!changelog.Resumed)
            {
                changelog.Committed = await connector.ResumeChangelogAsync(fresh, cancellationToken).ConfigureAwait(false);
                changelog.Resumed = true;
            }
        }
    }

    // After a step: each changelog output takes the tick's change, unless its sink already holds it.
    private void AccumulateChangelogs()
    {
        var tick = _program.TickCount;
        foreach (var (connector, output) in _outputs)
        {
            if (_changelog.TryGetValue(connector, out var changelog) && tick > changelog.Committed)
            {
                foreach (var (row, weight) in output.LastDelta)
                {
                    changelog.Pending.Add(row, weight);
                    changelog.HasPending = true;
                }
            }
        }
    }

    /// <summary>
    /// Snapshot engine state together with every source's committed cursor. The two
    /// commit atomically (the offsets ride in the snapshot manifest), so engine tick
    /// T and the cursors can never diverge. Called automatically at the end of
    /// <see cref="RunBatchAsync"/> when a checkpoint store is wired; exposed for a
    /// forced checkpoint (e.g. before a clean shutdown). Skipped when the engine has not
    /// ticked since the last checkpoint written or restored: state and cursors are then
    /// exactly what that checkpoint already holds, and an idle batch would otherwise pay a
    /// full state rewrite for nothing.
    /// </summary>
    public async ValueTask CheckpointAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfPoisoned();
        if (_checkpoint is null)
        {
            return;
        }

        // Even with nothing new to save: an idle batch writes the outputs too, and one that failed at the tick of
        // the last checkpoint may have left a sink half-written.
        ThrowIfOutputsBehind();
        if (_program.TickCount == _checkpointedTick)
        {
            return;
        }

        // A snapshot past a changelog change not yet written would drop it from the journal, and a
        // crash before the write would lose it: the sink does not hold it, and no replay brings it back.
        // That includes the batches a restore replayed and queued for the next write.
        foreach (var (connector, changelog) in _changelog)
        {
            if (changelog.HasPending || changelog.Replayed.Count > 0)
            {
                throw new InvalidOperationException(
                    $"changelog output '{connector.ViewName}' has changes not yet written: call WriteOutputsAsync before checkpointing");
            }
        }

        try
        {
            var offsets = _inputs
                .Select(b => new SourceCheckpoint(b.Connector.Name, b.Cursor.Serialize()))
                .ToList();
            await _program.SaveCheckpointAsync(_checkpoint, offsets, cancellationToken).ConfigureAwait(false);
            _checkpointedTick = _program.TickCount;

            // The snapshot covers every tick so far, journaled or not; drop what it supersedes.
            _pendingTicks.Clear();
            _batchesSinceSnapshot = 0;
            _sinceSnapshot.Restart();
            if (_journal is not null)
            {
                await _journal.TruncateThroughAsync(_checkpointedTick, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (DbspNet.Core.Circuit.DbspMemoryBudgetException e)
        {
            // docs/design-memory-limits.md, D3: out of memory in a checkpoint poisons (the store poisoned
            // the program already). An IOException is not caught here, and stays retryable.
            Poison(e);
            throw;
        }
        catch (Exception e) when (DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e) is not null)
        {
            throw PoisonWith(e, DbspNet.Core.Circuit.MemoryBudgetPhase.Checkpoint);
        }
    }

    /// <summary>
    /// Make the batch drained so far durable according to <see cref="Policy"/>: a snapshot
    /// (<see cref="CheckpointPolicy.EveryBatch"/>), or a tick-journal entry followed by a snapshot
    /// only when the policy's interval or batch count is reached. <see cref="RunBatchAsync"/> calls
    /// it after writing outputs; a caller driving <see cref="DrainAsync"/> and
    /// <see cref="WriteOutputsAsync"/> itself calls it in the same place. A no-op without a store.
    /// </summary>
    public async ValueTask CommitBatchAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfPoisoned();
        if (_checkpoint is null)
        {
            return;
        }

        ThrowIfOutputsBehind();
        if (!_policy.Journal)
        {
            await CheckpointAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        await AppendJournalAsync(cancellationToken).ConfigureAwait(false);

        var due = (_policy.SnapshotEveryBatches is { } n && _batchesSinceSnapshot >= n)
                  || (_policy.SnapshotInterval is { } t && _sinceSnapshot.Elapsed >= t);
        if (due)
        {
            await CheckpointAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    // Make the batch's drained ticks durable in the journal (a no-op when there are none).
    private async ValueTask AppendJournalAsync(CancellationToken cancellationToken)
    {
        if (_pendingTicks.Count > 0)
        {
            await _journal!.AppendAsync(_pendingTicks, cancellationToken).ConfigureAwait(false);
            _pendingTicks.Clear();
            _batchesSinceSnapshot++;
        }
    }

    /// <summary>Ingest every source version currently available (one engine tick per
    /// version, round-robin across sources) without writing outputs. Returns the number of
    /// ticks processed.</summary>
    // DBSPNET_TICK_TIMES=on: one stderr line per tick (source, ingest and step wall, GC pause and
    // collections during it) — where a slow drain loses its time. Diagnostic; off by default.
    private static readonly bool TickTimes = DbspNet.Core.Configuration.DbspNetSettings.Current.TickTimes;

    /// <summary>Diagnostic: called after every drained tick with the tick's ordinal in the drain
    /// (a harness samples live memory there; docs/design-bounded-memory.md §4), once that tick's source
    /// cursor has advanced, so <see cref="CheckpointAsync"/> from here records a resumable point. Null:
    /// nothing.</summary>
    public static Action<long>? AfterTick { get; set; }

    public async ValueTask<long> DrainAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfPoisoned();
        var before = _program.TickCount;
        try
        {
            return await DrainCoreAsync(cancellationToken).ConfigureAwait(false);
        }
        catch when (_fault is null && _program.TickCount != before)
        {
            // A failed read leaves the runner usable, with the ticks before it taken and their outputs, if there are
            // any, not written.
            _outputsBehind |= _outputs.Count > 0;
            throw;
        }
    }

    private async ValueTask<long> DrainCoreAsync(CancellationToken cancellationToken)
    {
        long ticks = 0;
        bool progressed;
        do
        {
            progressed = false;
            foreach (var b in _inputs)
            {
                var readStart = _profile is null && !TickTimes ? 0 : Stopwatch.GetTimestamp();
                var pause0 = TickTimes ? GC.GetTotalPauseDuration() : TimeSpan.Zero;
                int g0 = 0, g1 = 0, g2 = 0;
                if (TickTimes)
                {
                    (g0, g1, g2) = (GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2));
                }

                if (DbspNet.Core.Circuit.AllocCensus.Enabled)
                {
                    DbspNet.Core.Circuit.AllocCensus.Phase("ingest:" + b.Connector.Name);
                }

                var latest = await b.Connector.LatestOffsetAsync(cancellationToken).ConfigureAwait(false);
                if (latest is null || latest.CompareTo(b.Cursor) <= 0)
                {
                    continue;
                }

                var batch = await b.Connector.NextAsync(b.Cursor, cancellationToken).ConfigureAwait(false);
                if (batch is null)
                {
                    continue;
                }

                // From the version's first push to the end of its step, a throw leaves input queued or the program
                // partly stepped: poison (docs/design-robustness.md, Phase 3). A failed read before it is retriable,
                // and so is a rejected batch (InputContractException) anywhere before the step: the version's queued
                // pushes are discarded, nothing changed, and the cursor stays on the version
                // (docs/design-data-errors.md), so the drain fails with the rejection and a later one meets it again.
                long? clock;
                var touched = false;
                var stepping = false;
                try
                {
                    long pushTicks = 0;
                    long rows = 0;

                    // The version, for the metadata of the error rows its pushes log.
                    var source = new IngestSource(b.Connector.Name, batch.Offset.Serialize());
                    b.TableInput.Source = source;

                    // The version's row errors are counted and logged once all of its batches are in: a
                    // later batch's batch error rejects the whole version.
                    _program.IngestErrors.BeginVersion();
                    await foreach (var vb in batch.Content.WithCancellation(cancellationToken).ConfigureAwait(false))
                    {
                        touched = true;
                        if (_profile is null)
                        {
                            b.TableInput.PushArrow(vb);
                        }
                        else
                        {
                            if (DbspNet.Core.Circuit.AllocCensus.Enabled)
                            {
                                DbspNet.Core.Circuit.AllocCensus.Phase("push:" + b.Connector.Name);
                            }

                            var p0 = Stopwatch.GetTimestamp();
                            b.TableInput.PushArrow(vb);
                            pushTicks += Stopwatch.GetTimestamp() - p0;
                            if (DbspNet.Core.Circuit.AllocCensus.Enabled)
                            {
                                DbspNet.Core.Circuit.AllocCensus.Phase("ingest:" + b.Connector.Name);
                            }
                            rows += vb.Batch.Length;
                        }

                        source.RowBase += vb.Batch.Length;
                    }

                    b.TableInput.Source = null;
                    _program.IngestErrors.CommitVersion();

                    if (_profile is not null)
                    {
                        // read+decode wall = whole ingest span for this version minus the push time.
                        var ingestTicks = Stopwatch.GetTimestamp() - readStart;
                        _profile.Source(b.Connector.Name).Add(ingestTicks - pushTicks, pushTicks, rows);
                    }

                    touched = true;
                    stepping = true;
                    clock = AdvanceClockForStep();
                    var stepStart = _profile is null && !TickTimes ? 0 : Stopwatch.GetTimestamp();
                    if (DbspNet.Core.Circuit.AllocCensus.Enabled)
                    {
                        DbspNet.Core.Circuit.AllocCensus.Phase("step:" + b.Connector.Name);
                    }

                    _program.Step();
                    if (DbspNet.Core.Circuit.AllocCensus.Enabled)
                    {
                        DbspNet.Core.Circuit.AllocCensus.Phase("accumulate");
                    }

                    if (_profile is not null)
                    {
                        _profile.StepTicks += Stopwatch.GetTimestamp() - stepStart;
                    }

                    if (TickTimes)
                    {
                        var end = Stopwatch.GetTimestamp();
                        Console.Error.WriteLine(string.Create(
                            System.Globalization.CultureInfo.InvariantCulture,
                            $"TICK {ticks} source={b.Connector.Name} ingest_ms={(stepStart - readStart) * 1000.0 / Stopwatch.Frequency:F0} step_ms={(end - stepStart) * 1000.0 / Stopwatch.Frequency:F0} gc_pause_ms={(GC.GetTotalPauseDuration() - pause0).TotalMilliseconds:F0} gc={GC.CollectionCount(0) - g0}/{GC.CollectionCount(1) - g1}/{GC.CollectionCount(2) - g2}"));
                    }

                    AccumulateIncrementalChanges();
                    AccumulateChangelogs();
                }
                catch (InputContractException e) when (!stepping)
                {
                    b.TableInput.Source = null;
                    b.TableInput.DiscardQueued();
                    _program.IngestErrors.DiscardVersion();
                    _program.IngestErrors.CountRejected(b.TableInput.Name, e);
                    throw;
                }
                catch (Exception e) when (touched)
                {
                    // Out of memory not mapped by the circuit: a serial program's push (outside any step) is the
                    // ingest's; once stepping, the step's (one whose report the circuit could not allocate) or the
                    // accumulation after it, labelled Step as StepPoisoning labels the same work.
                    var phase = stepping ? DbspNet.Core.Circuit.MemoryBudgetPhase.Step : DbspNet.Core.Circuit.MemoryBudgetPhase.Ingest;
                    if (PoisonWith(e, phase) is var fault && !ReferenceEquals(fault, e))
                    {
                        throw fault;
                    }

                    throw;
                }
                finally
                {
                    // Not committed (a throw before the step): nothing of the version is counted.
                    _program.IngestErrors.DiscardVersion();
                }

                b.Cursor = batch.Offset;
                if (Journaling)
                {
                    _pendingTicks.Add(new JournalTick(_program.TickCount, b.Connector.Name, batch.Offset.Serialize(), clock));
                }

                // After the cursor moves, so a hook may checkpoint mid-batch (§5.30's restart point).
                AfterTick?.Invoke(ticks);
                ticks++;

                progressed = true;
            }
        }
        while (progressed);

        // A start tick: a program that has drained nothing yet steps once with no input, so its views
        // are SQL's over empty tables from the first batch on (a global aggregate's empty-set row,
        // COUNT 0, is there before any input arrives). A clock program's clock-only tick below does
        // the same. Journaled as a tick that read no source, which replay steps over.
        if (_program.TickCount == 0 && !_program.UsesClock)
        {
            StepPoisoning();
            if (Journaling)
            {
                _pendingTicks.Add(new JournalTick(_program.TickCount, null, null, null));
            }

            AfterTick?.Invoke(ticks);
            ticks++;
        }

        // A clock-only tick (docs/design-program-temporal.md §2 Q1): when time has moved since the
        // last step, step once more with no input, so this batch's output shows NOW() as of its end,
        // retractions of rows that aged out included. Feldera steps on a timer for the same reason.
        if (_program.UsesClock)
        {
            var current = _program.LogicalTime;
            var sample = _clock.Sample();
            if (current == long.MinValue || sample > current)
            {
                _program.AdvanceClock(sample);
                StepPoisoning();
                if (Journaling)
                {
                    _pendingTicks.Add(new JournalTick(_program.TickCount, null, null, sample));
                }

                AfterTick?.Invoke(ticks);
                ticks++;
            }
        }

        return ticks;
    }

    // An input-less step and its accumulation; a throw poisons the runner.
    private void StepPoisoning()
    {
        try
        {
            _program.Step();
            AccumulateIncrementalChanges();
            AccumulateChangelogs();
        }
        catch (Exception e)
        {
            if (PoisonWith(e, DbspNet.Core.Circuit.MemoryBudgetPhase.Step) is var fault && !ReferenceEquals(fault, e))
            {
                throw fault;
            }

            throw;
        }
    }

    /// <summary>Before a step of a program that reads <c>NOW()</c>: advance the clock to the larger
    /// of a fresh sample and its current value, and return it; null (and no sample) otherwise.</summary>
    private long? AdvanceClockForStep()
    {
        if (!_program.UsesClock)
        {
            return null;
        }

        var current = _program.LogicalTime;
        var sample = _clock.Sample();
        if (current == long.MinValue || sample > current)
        {
            _program.AdvanceClock(sample);
            return sample;
        }

        return current;
    }

    // Diagnostic: DBSPNET_OUTPUT_TRACE=<file> also gets each incremental write's runner-side times.
    private static readonly string? OutputTrace = DbspNet.Core.Configuration.DbspNetSettings.Current.OutputTrace;

    /// <summary>Full writes from a view's blocks (docs/design-bounded-memory.md §3h); on unless a test
    /// turns it off.</summary>
    internal bool ViewBlocks { get; set; } = true;

    /// <summary>Full writes made from a view's blocks so far (tests).</summary>
    internal int ViewBlockWrites { get; private set; }

    /// <summary>Whether the last full write from a view's blocks used native buffers (tests; D2).</summary>
    internal bool? LastViewBuildNative { get; private set; }

    /// <summary>Full writes from a view's blocks abandoned part way for the row path: a negative count or a block of
    /// another layout found after batches were written (tests; issue #71).</summary>
    internal int ViewBlockFallbacks { get; private set; }

    /// <summary>Full writes from a view's blocks the sink declined before anything was written, so the row path wrote
    /// the view (tests; a Delta table the streamed append cannot write, design-memory-limits.md §7.6).</summary>
    internal int ViewBlockDeclines { get; private set; }

    /// <summary>Full writes streamed by rows so far (tests; issue #71, design-memory-limits.md §7.7).</summary>
    internal int ViewRowWrites { get; private set; }

    /// <summary>Full writes streamed by rows abandoned part way for a whole-view write: a parallel view's negative
    /// count found after batches were written (tests; issue #71).</summary>
    internal int ViewRowFallbacks { get; private set; }

    /// <summary>Full writes by rows whose sink declined the session after a first batch was built (tests: a sink without
    /// the streamed contract gets no batch built, so it never declines; issue #71).</summary>
    internal int ViewRowDeclines { get; private set; }

    /// <summary>The batches of the last full write streamed by rows (tests; issue #71).</summary>
    internal int LastViewRowBatches { get; private set; }

    /// <summary>Runs after a sink commits a write, before the runner counts it done (tests: a failure there).</summary>
    internal Action<string>? AfterSinkCommit { get; set; }

    /// <summary>The batches of the last full write from a view's blocks (tests; issue #71).</summary>
    internal int LastViewBlockBatches { get; private set; }

    /// <summary>The managed bytes the last output write's batch buffers held for reuse (tests; issue #71).</summary>
    internal long LastOutputBufferBytes { get; private set; }

    /// <summary>Called with the view's name just before an incremental write calls its sink (tests).</summary>
    internal Action<string>? BeforeSinkCall { get; set; }

    /// <summary>Called with the view's name and the batch's number (from 1) before each batch of a full write from
    /// blocks goes to the sink (tests; issue #71).</summary>
    internal Action<string, int>? BeforeViewBatch { get; set; }

    // One output write's batch buffers (issue #71): reused by every full write from blocks in it, one view after
    // another, and let go when the write ends, so a steady state of delta writes holds none.
    private DbspNet.Persistence.Blocks.ViewArrow.OutputBuffers? _outputBuffers;

    // The batch of a full write from blocks in flight, for an output write's budget error (issue #71): 0 when none.
    private (int Batch, int Rows, long Bytes) _writingBatch;

    /// <summary>Write each output for the batch drained so far: the full view (Truncate), its net
    /// change (Incremental), or its change rows (Changelog: the batch is journaled first, and any
    /// batches a restore replayed that the sink lacks go out first, under their own ids). Call after
    /// <see cref="DrainAsync"/>, and before <see cref="CommitBatchAsync"/>.</summary>
    public async ValueTask WriteOutputsAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfPoisoned();
        var tick = _program.TickCount;

        // Behind until every output has been written: a commit in between is refused. Set before the changelog
        // setup, so that a failure there (an out-of-memory included) blocks commits too.
        _outputsBehind = true;
        _writingBatch = default;
        string? writing = null;
        RunnerOutput? writingOutput = null;
        try
        {
            try
            {
                await PrepareChangelogsAsync(tick, cancellationToken).ConfigureAwait(false);
                await WriteEachOutputAsync(tick, (view, output) => (writing, writingOutput) = (view, output), cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                // The batch buffers of this write's full writes from blocks go with it (issue #71).
                _outputBuffers?.Dispose();
                _outputBuffers = null;
            }
        }
        catch (Exception e) when (_program.CircuitFault is not null
            && (e is DbspNet.Core.Circuit.DbspMemoryBudgetException || DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e) is not null))
        {
            // The circuit faulted during the write and poisoned itself: a parallel program's output decode runs as a
            // data-parallel job on its workers, and a failed job aborts them for good (with its budget error, or the
            // original out-of-memory if even that could not be built). The circuit cannot run again, so the runner is
            // poisoned too: the one output-write out-of-memory that does (docs/design-memory-limits.md §6.4).
            Poison(e);
            throw;
        }
        catch (Exception e) when (_fault is null && writing is not null && DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e) is not null)
        {
            // §6.3: the budget error, without poisoning. Not when the write poisoned the runner (a sink that could not
            // be reset after the runner failed past its commit, §7.6): the error says nothing is poisoned, and the
            // retry it suggests would be refused, so the original propagates and Poisoned says the rest. The write changed no engine state; the sinks stay behind
            // (no commit until a write succeeds), and the next WriteOutputsAsync retries it in place.
            if (OutputWriteBudget(e, writing, writingOutput!) is var fault && !ReferenceEquals(fault, e))
            {
                throw fault;
            }

            throw;
        }

        _outputsBehind = false;
    }

    // docs/design-memory-limits.md §6.3: an out-of-memory writing <view> becomes the budget error naming it and its
    // estimate, which poisons nothing; the original if even that cannot be built. Never throws.
    private Exception OutputWriteBudget(Exception e, string view, RunnerOutput output)
    {
        try
        {
            long bytes = 0;
            try
            {
                bytes = output.ViewBytes;
            }
#pragma warning disable CA1031 // the report names the view without its size rather than fail
            catch (Exception)
#pragma warning restore CA1031
            {
            }

            return DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e) is { } oom
                ? _program.OutputBudgetExceeded(oom, view, bytes, _writingBatch) ?? e
                : e;
        }
#pragma warning disable CA1031 // the original stays the error if the report cannot be built
        catch (Exception)
#pragma warning restore CA1031
        {
            return e;
        }
    }

    // Before any view is written: resume the changelog sinks and journal the batch, then queue each changelog
    // output's pending change under this tick.
    private async ValueTask PrepareChangelogsAsync(long tick, CancellationToken cancellationToken)
    {
        if (_changelog.Count > 0)
        {
            // No restore in this process: the engine started from nothing, so the sinks drop what an
            // earlier run wrote. Before the journal append: a restart that finds the batch journaled
            // resumes the sinks as they are, and would keep those rows.
            await ResumeChangelogsAsync(fresh: true, cancellationToken).ConfigureAwait(false);

            // Journal first: a crash after a changelog write and before the snapshot must find the
            // batch's ticks in the journal, or the restart would read the sources afresh and could
            // cut the batch at another tick than the id the sink recorded.
            if (Journaling)
            {
                await AppendJournalAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        // This batch's changes join each changelog output's queue under this tick before anything is
        // written: whichever write fails, every batch keeps its id. (A retry through RunBatchAsync drains
        // first, and would otherwise merge a batch still pending into the next one, under its id.)
        QueuePendingChangelogs(tick);
    }

    // Write every output in turn; `writing` is told which view each write is for, before it starts.
    private async ValueTask WriteEachOutputAsync(long tick, Action<string, RunnerOutput> writing, CancellationToken cancellationToken)
    {
        foreach (var (connector, output) in _outputs)
        {
            writing(connector.ViewName, output);
            if (_changelog.TryGetValue(connector, out var changelog))
            {
                // Each batch in order, under its own id, dequeued only once written: a failed write is
                // retried with the same batch, before any later one.
                while (changelog.Replayed.TryPeek(out var replayed))
                {
                    var again = ArrowExtensions.ToArrowChangelog(output.Schema, replayed.Changes);
                    await connector.WriteDeltaAsync(again.Rows, again.Weights, replayed.BatchId, cancellationToken).ConfigureAwait(false);
                    changelog.Committed = replayed.BatchId;
                    changelog.Replayed.Dequeue();
                }

                continue;
            }

            if (DbspNet.Core.Circuit.AllocCensus.Enabled)
            {
                DbspNet.Core.Circuit.AllocCensus.Phase("output:" + connector.ViewName);
            }

            if (_incremental.TryGetValue(connector, out var incremental))
            {
                var t0 = Stopwatch.GetTimestamp();
                try
                {
                    await WriteIncrementalAsync(connector, output, incremental, tick, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception e) when (incremental.Handed)
                {
                    // The sink may hold part of the change: the next write carries the whole view, which the
                    // sink takes as a first write (IOutputConnector.ApplyChangesAsync). The engine's state is
                    // intact; no poison. A failure before the sink was called (an out-of-memory building the
                    // change, say) keeps the change in Unsent instead: the sink saw nothing, and expects a
                    // delta next (docs/design-memory-limits.md §6.4).
                    incremental.Written = false;
                    if (incremental.Committed)
                    {
                        // The sink's call succeeded and the runner failed after it: the sink counts the write done,
                        // and would take the whole view next as a change. Reset it, so the retry is its first write
                        // (design-memory-limits.md §7.6). First, before the cleanup below allocates: an out-of-memory
                        // there must not skip the reset.
                        await ResetAfterCommitAsync(connector, e).ConfigureAwait(false);
                    }

                    incremental.Pending = new ZSetBuilder<StructuralRow, Z64>();
                    incremental.Unsent.Clear();
                    throw;
                }

                if (OutputTrace is { } trace)
                {
                    DbspNet.Core.Configuration.DiagnosticFile.Append(trace, $"RUNNER {connector.ViewName} total={Stopwatch.GetElapsedTime(t0).TotalMilliseconds:F0}\n");
                }

                continue;
            }

            // Streamed when the sink can take it (issue #71, design-memory-limits.md §7.7): from the view's blocks, else
            // by rows. Otherwise the whole view, enumerated (a parallel view formed for this write only, not cached
            // until the next step).
            if (await WriteFullStreamedAsync(connector, output, incremental: null, tick, cancellationToken).ConfigureAwait(false))
            {
                continue;
            }

            if (_profile is null)
            {
                var arrow = ArrowExtensions.ToArrowView(output.Schema, output.EnumerateView());
                await connector.WriteViewAsync(arrow.Rows, arrow.Weights, tick, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                var m0 = Stopwatch.GetTimestamp();
                var arrow = ArrowExtensions.ToArrowView(output.Schema, output.EnumerateView());
                var matTicks = Stopwatch.GetTimestamp() - m0;
                long rows = arrow.Rows.Length;
                var w0 = Stopwatch.GetTimestamp();
                await connector.WriteViewAsync(arrow.Rows, arrow.Weights, tick, cancellationToken).ConfigureAwait(false);
                _profile.Output(connector.ViewName).Add(matTicks, Stopwatch.GetTimestamp() - w0, rows);
            }
        }
    }

    private void AccumulateIncrementalChanges()
    {
        foreach (var (connector, output) in _outputs)
        {
            if (_incremental.TryGetValue(connector, out var incremental) && incremental.Written)
            {
                foreach (var (row, weight) in output.LastDelta)
                {
                    incremental.Pending.Add(row, weight);
                }
            }
        }
    }

    // The engine holds ticks that some sink may not, and no WriteOutputsAsync has succeeded since: an output
    // write failed, or a drain failed after some of its ticks. Outputs are written before the batch's commit (docs/persistence.md, "Crash recovery"), so
    // no commit or checkpoint may record cursors past what they hold until a write succeeds.
    private bool _outputsBehind;

    private void ThrowIfOutputsBehind()
    {
        if (_outputsBehind)
        {
            throw new InvalidOperationException(
                "the sinks are behind the engine, since a batch ended before all of its outputs were written: run a batch, or call " +
                "WriteOutputsAsync until it succeeds, before committing");
        }
    }

    private void QueuePendingChangelogs(long tick)
    {
        foreach (var changelog in _changelog.Values)
        {
            if (changelog.HasPending)
            {
                // Room first, and the fresh builder: once Build has consumed Pending, nothing may fail to
                // allocate before the change is queued (docs/design-memory-limits.md §6.4).
                changelog.Replayed.EnsureCapacity(changelog.Replayed.Count + 1);
                var fresh = new ZSetBuilder<StructuralRow, Z64>();
                changelog.Replayed.Enqueue((tick, changelog.Pending.Build()));
                changelog.Pending = fresh;
                changelog.HasPending = false;
            }
        }
    }

    // The change to send: what earlier failed writes took and never sent, then Pending, merged into one. Pending
    // is swapped for a fresh builder before anything else allocates, and Unsent changes only once the merge is
    // built, so an out-of-memory anywhere here loses nothing.
    private static ZSet<StructuralRow, Z64> TakeUnsentChange(IncrementalOutput incremental)
    {
        var unsent = incremental.Unsent;
        unsent.EnsureCapacity(unsent.Count + 1);
        var fresh = new ZSetBuilder<StructuralRow, Z64>();
        var pending = incremental.Pending.Build();
        incremental.Pending = fresh;
        if (pending.Count > 0)
        {
            unsent.Add(pending);
        }

        if (unsent.Count <= 1)
        {
            return unsent.Count == 0 ? ZSet<StructuralRow, Z64>.Empty : unsent[0];
        }

        var merged = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var change in unsent)
        {
            foreach (var (row, weight) in change)
            {
                merged.Add(row, weight);
            }
        }

        var built = merged.Build();
        unsent.Clear();
        unsent.Add(built);
        return built;
    }

    private async ValueTask WriteIncrementalAsync(
        IOutputConnector connector, RunnerOutput output, IncrementalOutput incremental, long tick,
        CancellationToken cancellationToken)
    {
        incremental.Handed = false;
        incremental.Committed = false;

        // The first write in this process carries the whole view (the connector truncates
        // the sink first); later writes carry the net change since the previous one.
        // The first is streamed one batch at a time when the sink can take it (issue #71): from the view's blocks
        // (docs/design-bounded-memory.md §3h), else by rows (design-memory-limits.md §7.7). Otherwise it is one
        // whole-view call, below.
        if (!incremental.Written
            && await WriteFullStreamedAsync(connector, output, incremental, tick, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        var m0 = Stopwatch.GetTimestamp();
        var a0 = OutputTrace is null ? 0 : GC.GetTotalAllocatedBytes(precise: true);
        // The first write streams the view (a lazily restored view is never read into memory).
        var source = incremental.Written ? TakeUnsentChange(incremental) : output.EnumerateView();
        var a1 = OutputTrace is null ? 0 : GC.GetTotalAllocatedBytes(precise: true);
        var changes = incremental.Written
            ? ArrowExtensions.ToArrowChanges(output.Schema, (ZSet<StructuralRow, Z64>)source)
            : ArrowExtensions.ToArrowChanges(output.Schema, source);
        var matTicks = Stopwatch.GetTimestamp() - m0;
        var a2 = OutputTrace is null ? 0 : GC.GetTotalAllocatedBytes(precise: true);

        var w0 = Stopwatch.GetTimestamp();
        BeforeSinkCall?.Invoke(connector.ViewName);
        incremental.Handed = true;
        incremental.Unsent.Clear();
        await connector.ApplyChangesAsync(changes.Inserts, changes.InsertKeys, changes.Deletes, tick, cancellationToken)
            .ConfigureAwait(false);
        incremental.Committed = true;
        AfterSinkCommit?.Invoke(connector.ViewName);
        if (OutputTrace is { } outputTrace)
        {
            var a3 = GC.GetTotalAllocatedBytes(precise: true);
            DbspNet.Core.Configuration.DiagnosticFile.Append(outputTrace, $"RUNNER-SPLIT {connector.ViewName} mat={matTicks * 1000.0 / Stopwatch.Frequency:F0} apply={Stopwatch.GetElapsedTime(w0).TotalMilliseconds:F0} rows={changes.Inserts.Length} form_mib={(a1 - a0) / 1048576.0:F0} arrow_mib={(a2 - a1) / 1048576.0:F0} apply_mib={(a3 - a2) / 1048576.0:F0}\n");
        }
        incremental.Written = true;
        _profile?.Output(connector.ViewName).Add(
            matTicks, Stopwatch.GetTimestamp() - w0, changes.Inserts.Length + changes.Deletes.Count);
    }

    // The runner failed after the sink committed its write: reset the sink, so the retry's whole view is its first
    // write. An Incremental connector that cannot reset would take that view as a change, so the runner is poisoned
    // instead (RecoverAsync then fails too: create a new runner, whose first write truncates the sink).
    private async ValueTask ResetAfterCommitAsync(IOutputConnector connector, Exception failure)
    {
        try
        {
            await connector.ResetAsync(CancellationToken.None).ConfigureAwait(false);
        }
#pragma warning disable CA1031 // any reset failure leaves the sink ahead of the runner: poison, and rethrow the original
        catch (Exception)
#pragma warning restore CA1031
        {
            Poison(failure);
        }
    }

    // How a streamed full write ended.
    private enum StreamOutcome
    {
        // Committed: the write is done.
        Written,

        // Nothing reached the sink: the view cannot be read this way from the start. Try the next source.
        NotStarted,

        // The sink cannot stream this write (BeginViewWriteAsync or BeginViewAsync returned null), and staged nothing.
        Declined,

        // The source refused part way (a negative count, a block of another layout): the session was abandoned, nothing
        // committed. Try the next source.
        Refused,
    }

    // A view's full write, streamed (issue #71): each batch is built into the write's reused buffers and handed to the
    // sink's session before the next is built, so the write holds one batch, whatever the view's size. A Truncate
    // write (incremental null) replaces the sink's contents; an Incremental one is the connector's first write. First
    // from the view's blocks (docs/design-bounded-memory.md §3h; for Incremental only to a sink that takes block entries
    // as keys), then by rows (design-memory-limits.md §7.7). False, with nothing committed, when neither wrote it: the
    // sink cannot stream, or the rows refused (a parallel view with a negative count): the caller writes it whole.
    private async ValueTask<bool> WriteFullStreamedAsync(
        IOutputConnector connector, RunnerOutput output, IncrementalOutput? incremental, long tick, CancellationToken cancellationToken)
    {
        // A connector that does not implement BeginViewWriteAsync cannot stream: no batch is built for it. (An
        // Incremental write from blocks goes through IBlockOutputConnector instead.)
        var streams = StreamsFullWrites(connector);
        var fromBlocks = incremental is null ? streams : connector is IBlockOutputConnector;
        if (!streams && !fromBlocks)
        {
            return false;
        }

        var buffers = _outputBuffers ??= new DbspNet.Persistence.Blocks.ViewArrow.OutputBuffers(DbspNet.Persistence.Blocks.ViewArrow.Native);
        var arrowSchema = ArrowSchemaBridge.ToArrow(output.Schema);
        if (fromBlocks && ViewBlocks && output.ViewTraces is { } traces)
        {
            using var blocks = DbspNet.Persistence.Blocks.ViewStream.Open(arrowSchema, traces, buffers);
            if (blocks is not null)
            {
                var source = new BlockBatches(blocks);
                var outcome = await StreamFullAsync(
                    connector, output, incremental, source, BeginFrom(connector, incremental is not null, blocks: true, tick), tick, cancellationToken).ConfigureAwait(false);
                if (outcome == StreamOutcome.Written)
                {
                    ViewBlockWrites++;
                    LastViewBlockBatches = blocks.Batches;
                    return true;
                }

                if (outcome == StreamOutcome.Refused)
                {
                    ViewBlockFallbacks++;
                }
                else if (outcome == StreamOutcome.Declined)
                {
                    ViewBlockDeclines++;
                }
            }
        }

        if (!streams)
        {
            return false;
        }

        using var rows = DbspNet.Persistence.Blocks.RowStream.Open(output.Schema, arrowSchema, output.EnumerateShards(), buffers);
        var rowOutcome = await StreamFullAsync(
            connector, output, incremental, new RowBatches(rows), BeginFrom(connector, incremental is not null, blocks: false, tick), tick, cancellationToken).ConfigureAwait(false);
        if (rowOutcome == StreamOutcome.Written)
        {
            ViewRowWrites++;
            LastViewRowBatches = rows.Batches;
            return true;
        }

        if (rowOutcome == StreamOutcome.Refused)
        {
            ViewRowFallbacks++;
        }
        else if (rowOutcome == StreamOutcome.Declined)
        {
            ViewRowDeclines++;
        }

        return false;
    }

    // Whether the connector's type implements IOutputConnector.BeginViewWriteAsync rather than inheriting its default
    // (which returns null), by type, once.
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<Type, bool> StreamingTypes = new();

    private static bool StreamsFullWrites(IOutputConnector connector) =>
        StreamingTypes.GetOrAdd(connector.GetType(), static type =>
        {
            var map = type.GetInterfaceMap(typeof(IOutputConnector));
            var at = Array.FindIndex(map.InterfaceMethods, m => m.Name == nameof(IOutputConnector.BeginViewWriteAsync));
            return map.TargetMethods[at].DeclaringType != typeof(IOutputConnector);
        });

    // The sink's session for a streamed full write: its block-entry session for an Incremental write from blocks, its
    // public one otherwise.
    private static Func<CancellationToken, ValueTask<IViewWriteSession?>> BeginFrom(IOutputConnector connector, bool incremental, bool blocks, long tick) =>
        incremental && blocks
            ? async ct => await ((IBlockOutputConnector)connector).BeginViewAsync(tick, ct).ConfigureAwait(false)
            : ct => connector.BeginViewWriteAsync(tick, ct);

    private async ValueTask<StreamOutcome> StreamFullAsync(
        IOutputConnector connector, RunnerOutput output, IncrementalOutput? incremental, IOutputBatches source,
        Func<CancellationToken, ValueTask<IViewWriteSession?>> begin, long tick, CancellationToken cancellationToken)
    {
        var buffers = _outputBuffers!;
        var ba0 = OutputTrace is null ? 0 : GC.GetTotalAllocatedBytes(precise: true);
        long buildTicks = 0, sinkTicks = 0, buildBytes = 0;
        var b0 = Stopwatch.GetTimestamp();

        // The first batch is built before the sink is called: a view that cannot be read this way from the start
        // touches no sink. A batch being built is named without sizes (not known yet).
        _writingBatch = (1, -1, -1);
        var batch = source.Next();
        _writingBatch = default;
        buildTicks += Stopwatch.GetTimestamp() - b0;
        buildBytes += OutputTrace is null ? 0 : GC.GetTotalAllocatedBytes(precise: true) - ba0;
        if (source.Refused)
        {
            return StreamOutcome.NotStarted;
        }

        LastViewBuildNative = buffers.IsNative;
        BeforeSinkCall?.Invoke(connector.ViewName);
        if (incremental is not null)
        {
            incremental.Handed = true;
        }

        var session = await begin(cancellationToken).ConfigureAwait(false);
        if (session is null)
        {
            // The sink cannot take a streamed write (engineered-wood refuses the table, or the connector does not
            // stream): it staged nothing, and the caller writes the view another way (design-memory-limits.md §7.6).
            if (incremental is not null)
            {
                incremental.Handed = false;
            }

            return StreamOutcome.Declined;
        }

        try
        {
            while (batch is { } b)
            {
                _writingBatch = (source.Batches, b.Rows, b.Bytes);
                BeforeViewBatch?.Invoke(connector.ViewName, source.Batches);
                var w0 = Stopwatch.GetTimestamp();
                await source.AddAsync(session, keyed: incremental is not null, cancellationToken).ConfigureAwait(false);
                sinkTicks += Stopwatch.GetTimestamp() - w0;
                var n0 = Stopwatch.GetTimestamp();
                var nb0 = OutputTrace is null ? 0 : GC.GetTotalAllocatedBytes(precise: true);
                _writingBatch = (source.Batches + 1, -1, -1);
                batch = source.Next();
                buildTicks += Stopwatch.GetTimestamp() - n0;
                buildBytes += OutputTrace is null ? 0 : GC.GetTotalAllocatedBytes(precise: true) - nb0;
            }

            _writingBatch = default;
            if (source.Refused)
            {
                // Batches written so far are abandoned with the session (deleted, never committed): the caller writes
                // the view another way, as a first write.
                return StreamOutcome.Refused;
            }

            var c0 = Stopwatch.GetTimestamp();
            await session.CompleteAsync(cancellationToken).ConfigureAwait(false);
            if (incremental is not null)
            {
                incremental.Committed = true;
            }

            AfterSinkCommit?.Invoke(connector.ViewName);
            sinkTicks += Stopwatch.GetTimestamp() - c0;
        }
        finally
        {
            // _writingBatch is left as it is on a failure: the output write's budget error names the batch.
            await session.DisposeAsync().ConfigureAwait(false);
        }

        LastOutputBufferBytes = buffers.HeldBytes;
        if (OutputTrace is { } trace)
        {
            var total = (GC.GetTotalAllocatedBytes(precise: true) - ba0) / 1048576.0;
            DbspNet.Core.Configuration.DiagnosticFile.Append(trace, FormattableString.Invariant(
                $"RUNNER-SPLIT {connector.ViewName} {source.Kind}={source.Batches} mat={buildTicks * 1000.0 / Stopwatch.Frequency:F0} apply={sinkTicks * 1000.0 / Stopwatch.Frequency:F0} rows={source.Rows} form_mib=0 arrow_mib={buildBytes / 1048576.0:F0} total_mib={total:F0}\n"));
        }

        if (incremental is not null)
        {
            incremental.Pending = new ZSetBuilder<StructuralRow, Z64>();
            incremental.Written = true;
        }

        _profile?.Output(connector.ViewName).Add(buildTicks, sinkTicks, source.Rows);
        return StreamOutcome.Written;
    }

    // A streamed full write's batches, from the view's blocks or its rows.
    private interface IOutputBatches
    {
        // "blocks" or "rows", for the output trace.
        string Kind { get; }

        bool Refused { get; }

        int Batches { get; }

        long Rows { get; }

        (int Rows, long Bytes)? Next();

        // The current batch to the session, keyed (Incremental: its block entries or rows) or not (Truncate).
        ValueTask AddAsync(IViewWriteSession session, bool keyed, CancellationToken cancellationToken);
    }

    private sealed class BlockBatches(DbspNet.Persistence.Blocks.ViewStream stream) : IOutputBatches
    {
        private DbspNet.Persistence.Blocks.ViewBatch? _batch;

        public string Kind => "blocks";

        public bool Refused => stream.Refused;

        public int Batches => stream.Batches;

        public long Rows => stream.Rows;

        public (int Rows, long Bytes)? Next()
        {
            _batch = stream.Next();
            return _batch is { } b ? (b.Batch.Length, b.Bytes) : null;
        }

        public ValueTask AddAsync(IViewWriteSession session, bool keyed, CancellationToken cancellationToken) =>
            keyed
                ? ((IBlockViewWriteSession)session).AddEntriesAsync(_batch!.Batch, _batch.Entries, cancellationToken)
                : session.AddAsync(_batch!.Batch, null, cancellationToken);
    }

    private sealed class RowBatches(DbspNet.Persistence.Blocks.RowStream stream) : IOutputBatches
    {
        private DbspNet.Persistence.Blocks.RowBatch? _batch;

        public string Kind => "rows";

        public bool Refused => stream.Refused;

        public int Batches => stream.Batches;

        public long Rows => stream.Rows;

        public (int Rows, long Bytes)? Next()
        {
            _batch = stream.Next();
            return _batch is { } b ? (b.Batch.Length, b.Bytes) : null;
        }

        public ValueTask AddAsync(IViewWriteSession session, bool keyed, CancellationToken cancellationToken) =>
            session.AddAsync(_batch!.Batch, keyed ? _batch.Rows : null, cancellationToken);
    }

    /// <summary>
    /// Convenience: drain all available versions, write every output, then — if a
    /// checkpoint store is wired — snapshot engine state + cursors. The checkpoint
    /// is inside the returned batch's measured span on purpose: a batch is only
    /// really "done" once its state is durable, so the honest per-batch number is
    /// step + output write + checkpoint.
    /// </summary>
    public async ValueTask<long> RunBatchAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfPoisoned();
        if (_profile is not null)
        {
            // Per-batch report: clear the prior batch's accumulators so each
            // Resume→RunBatch prints a clean profile (comparable across batches).
            _profile.Reset();
            _profile.BeginGc();
            _program.ProfileOperators = true;
            _program.ResetOperatorProfile();
        }

        var wall0 = Stopwatch.GetTimestamp();
        var ticks = await DrainAsync(cancellationToken).ConfigureAwait(false);
        await WriteOutputsAsync(cancellationToken).ConfigureAwait(false);

        if (DbspNet.Core.Circuit.AllocCensus.Enabled)
        {
            DbspNet.Core.Circuit.AllocCensus.Phase("checkpoint");
        }

        if (_checkpoint is not null)
        {
            var c0 = _profile is null ? 0 : Stopwatch.GetTimestamp();
            await CommitBatchAsync(cancellationToken).ConfigureAwait(false);
            if (_profile is not null)
            {
                _profile.CheckpointTicks = Stopwatch.GetTimestamp() - c0;
            }
        }

        if (DbspNet.Core.Circuit.AllocCensus.Enabled)
        {
            DbspNet.Core.Circuit.AllocCensus.Phase("report");
        }

        if (_profile is not null)
        {
            _profile.TotalTicks = Stopwatch.GetTimestamp() - wall0;
            _profile.EngineTicks = ticks;
            // The batch's GC totals, read before the operator profile: collecting it reads every
            // operator's RetainedRows, which decodes blocked traces to count their keys.
            _profile.EndGc();
            var report = _profile.BuildReport(
                _program.CollectOperatorProfile(), Workers, _program.CollectOperatorProfilePerWorker());
            // DBSPNET_STATE_ATTRIBUTION=1: where the retained state lives, by view and role (slow; a census).
            if (_program.StateAttributionReport() is { } attribution)
            {
                report += attribution;
            }

            Console.Error.WriteLine(report);

            // Optionally persist the report so it survives harness container teardown:
            // point DBSPNET_PROFILE_FILE at a mounted path (e.g. /data/processed/dbspnet).
            if (DbspNet.Core.Configuration.DbspNetSettings.Current.ProfileFile is { } file)
            {
                // Best-effort: a profile-file write must never fail the batch.
                DbspNet.Core.Configuration.DiagnosticFile.Append(file, report + Environment.NewLine);
            }
        }

        return ticks;
    }

    private sealed class InputBinding(IInputConnector connector, RunnerInput tableInput, IConnectorOffset cursor)
    {
        public IInputConnector Connector { get; } = connector;

        public RunnerInput TableInput { get; set; } = tableInput;

        public IConnectorOffset Cursor { get; set; } = cursor;
    }

    // Accumulates a batch's wall-clock across the four phases (input read+decode,
    // input push, engine step, output materialize + write), split by source /
    // output, plus the per-operator profile from the circuit. Only allocated when
    // DBSPNET_PROFILE is set. Ticks are Stopwatch ticks throughout.
    private sealed class BatchProfile
    {
        private static readonly double MsPerTick = 1000.0 / Stopwatch.Frequency;

        private readonly Dictionary<string, PhaseAcc> _sources = new(StringComparer.Ordinal);
        private readonly Dictionary<string, PhaseAcc> _outputs = new(StringComparer.Ordinal);

        public long StepTicks;
        public long CheckpointTicks;
        public long TotalTicks;
        public long EngineTicks;

        private long _allocStart;
        private int _gen0Start;
        private int _gen1Start;
        private int _gen2Start;
        private TimeSpan _pauseStart;
        private (long Alloc, int Gen0, int Gen1, int Gen2, TimeSpan Pause)? _end;

        public void Reset()
        {
            _sources.Clear();
            _outputs.Clear();
            StepTicks = 0;
            CheckpointTicks = 0;
            TotalTicks = 0;
            EngineTicks = 0;
        }

        public void BeginGc()
        {
            _allocStart = GC.GetTotalAllocatedBytes();
            _gen0Start = GC.CollectionCount(0);
            _gen1Start = GC.CollectionCount(1);
            _gen2Start = GC.CollectionCount(2);
            _pauseStart = GC.GetTotalPauseDuration();
            _end = null;
        }

        /// <summary>Freeze the batch's GC totals, so the report's own work does not count.</summary>
        public void EndGc() =>
            _end = (GC.GetTotalAllocatedBytes(), GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2), GC.GetTotalPauseDuration());

        public PhaseAcc Source(string name) => Get(_sources, name);

        public PhaseAcc Output(string name) => Get(_outputs, name);

        private static PhaseAcc Get(Dictionary<string, PhaseAcc> map, string name)
        {
            if (!map.TryGetValue(name, out var acc))
            {
                acc = new PhaseAcc();
                map[name] = acc;
            }

            return acc;
        }

        public string BuildReport(
            IReadOnlyList<OperatorProfile> operators,
            int workers,
            IReadOnlyList<IReadOnlyList<OperatorProfile>>? perWorker = null)
        {
            static double Ms(long ticks) => ticks * MsPerTick;

            var sb = new StringBuilder();
            sb.AppendLine();
            sb.AppendLine("===== DBSPNET BATCH PROFILE =====");
            // Self-stamp the running build so a profile is never ambiguous about
            // which engine commit produced it: the SDK stamps the git commit into the
            // informational version ("<version>+<sha>") when it builds from a clone.
            sb.AppendLine(FormattableString.Invariant($"engine build: {EngineBuild}"));
            sb.AppendLine(FormattableString.Invariant(
                $"batch wall {Ms(TotalTicks):F0} ms over {EngineTicks} engine tick(s), workers W={workers}"));
            if (workers > 1)
            {
                // Operator rows are summed over the W replicas: worker time, not wall, so
                // their shares of "engine step" (a wall time) can exceed 100%.
                sb.AppendLine("operator times are summed over workers (CPU time, not wall)");
            }
            var end = _end ?? (GC.GetTotalAllocatedBytes(), GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2), GC.GetTotalPauseDuration());
            var allocGiB = (end.Alloc - _allocStart) / (1024.0 * 1024.0 * 1024.0);
            sb.AppendLine(FormattableString.Invariant(
                $"allocated {allocGiB:F2} GiB   GC gen0/1/2 = {end.Gen0 - _gen0Start}/{end.Gen1 - _gen1Start}/{end.Gen2 - _gen2Start}   ServerGC={System.Runtime.GCSettings.IsServerGC} procs={Environment.ProcessorCount}   GC pause {(end.Pause - _pauseStart).TotalMilliseconds:F0} ms"));

            // How big the retained state is, per row: the live heap (as of the last GC) over
            // every row that stateful operators hold (traces, aggregates, windows, views).
            var retained = operators.Where(o => o.RetainedRows > 0).Sum(o => o.RetainedRows);
            var heapGiB = GC.GetGCMemoryInfo().HeapSizeBytes / (1024.0 * 1024.0 * 1024.0);
            sb.AppendLine(FormattableString.Invariant(
                $"retained state rows {retained:N0}   GC heap {heapGiB:F2} GiB   ≈ {(retained > 0 ? heapGiB * 1024 * 1024 * 1024 / retained : 0):F0} B/retained row"));

            var readMs = _sources.Values.Sum(v => Ms(v.ReadTicks));
            var pushMs = _sources.Values.Sum(v => Ms(v.PushTicks));
            var matMs = _outputs.Values.Sum(v => Ms(v.ReadTicks));
            var writeMs = _outputs.Values.Sum(v => Ms(v.PushTicks));
            var stepMs = Ms(StepTicks);
            sb.AppendLine();
            sb.AppendLine("-- phases (share of batch wall) --");
            AppendPhase(sb, "input read+decode", readMs, TotalTicks);
            AppendPhase(sb, "input push (obj[])", pushMs, TotalTicks);
            AppendPhase(sb, "engine step", stepMs, TotalTicks);
            AppendPhase(sb, "output materialize", matMs, TotalTicks);
            AppendPhase(sb, "output write (Delta)", writeMs, TotalTicks);
            AppendPhase(sb, "checkpoint save", Ms(CheckpointTicks), TotalTicks);

            sb.AppendLine();
            sb.AppendLine("-- per-source ingest (read+decode / push, rows) --");
            foreach (var (name, v) in _sources.OrderByDescending(kv => kv.Value.ReadTicks + kv.Value.PushTicks))
            {
                sb.AppendLine(FormattableString.Invariant(
                    $"  {name,-28} read {Ms(v.ReadTicks),8:F0} ms  push {Ms(v.PushTicks),7:F0} ms  rows {v.Rows}"));
            }

            sb.AppendLine();
            sb.AppendLine("-- per-output write (materialize / write, rows) --");
            foreach (var (name, v) in _outputs.OrderByDescending(kv => kv.Value.ReadTicks + kv.Value.PushTicks))
            {
                sb.AppendLine(FormattableString.Invariant(
                    $"  {name,-28} mat {Ms(v.ReadTicks),8:F0} ms  write {Ms(v.PushTicks),7:F0} ms  rows {v.Rows}"));
            }

            sb.AppendLine();
            sb.AppendLine("-- top operators by cumulative step time --");
            // DBSPNET_PROFILE_TOP=<n> lists more (every operator of a many-operator view).
            var top = DbspNet.Core.Configuration.DbspNetSettings.Current.ProfileTop;
            foreach (var op in operators.OrderByDescending(o => o.CumulativeMs).Take(top))
            {
                var share = stepMs > 0 ? op.CumulativeMs / stepMs * 100.0 : 0.0;
                sb.AppendLine(FormattableString.Invariant(
                    $"  [{op.Index,4}] {op.Name,-24} {op.CumulativeMs,8:F1} ms ({share,4:F1}%)  alloc {op.AllocBytes / (1024.0 * 1024.0),8:F1} MiB  state={op.RetainedRows,-8} out={op.LastOutputRows,-6} {op.Label}"));
            }

            // The same operators ranked by their own work: GC pauses (which stop every worker and land
            // wherever each one is) and exchange barrier wait taken out. This ranking, not the one above,
            // says which operators cost the most (docs/design-tpcdi-batch1.md §6b).
            var allMs = operators.Sum(o => o.CumulativeMs);
            var allGc = operators.Sum(o => o.GcPauseMs);
            var allWork = operators.Sum(o => o.WorkMs);
            sb.AppendLine();
            sb.AppendLine(FormattableString.Invariant(
                $"-- top operators by own work (ex-GC; exchanges also ex-wait): work {allWork:F0} ms + gc {allGc:F0} ms + wait {allMs - allWork - allGc:F0} ms = {allMs:F0} ms --"));
            foreach (var op in operators.OrderByDescending(o => o.WorkMs).Take(top))
            {
                var share = allWork > 0 ? op.WorkMs / allWork * 100.0 : 0.0;
                sb.AppendLine(FormattableString.Invariant(
                    $"  [{op.Index,4}] {op.Name,-24} work {op.WorkMs,8:F1} ms ({share,4:F1}% of work)  gc {op.GcPauseMs,8:F1} ms  of {op.CumulativeMs,8:F1} ms  alloc {op.AllocBytes / (1024.0 * 1024.0),8:F1} MiB  state={op.RetainedRows,-8} {op.Label}"));
            }

            // By VIEW: sums time and allocation across every operator a view owns, so the
            // costliest views (and how much of each is ApplyOp) can be ranked directly.
            sb.AppendLine();
            sb.AppendLine("-- by view (cumulative; top 20) --");
            var byView = operators
                .GroupBy(o => o.Label)
                .Select(g => (
                    View: g.Key,
                    Count: g.Count(),
                    Ms: g.Sum(o => o.CumulativeMs),
                    Work: g.Sum(o => o.WorkMs),
                    Gc: g.Sum(o => o.GcPauseMs),
                    Alloc: g.Sum(o => o.AllocBytes),
                    ApplyMs: g.Where(o => o.Name == "ApplyOp").Sum(o => o.CumulativeMs)))
                .OrderByDescending(g => g.Ms)
                .Take(20);
            foreach (var g in byView)
            {
                var msShare = stepMs > 0 ? g.Ms / stepMs * 100.0 : 0.0;
                sb.AppendLine(FormattableString.Invariant(
                    $"  {g.View,-28} x{g.Count,-4} {g.Ms,8:F1} ms ({msShare,4:F1}%)  work {g.Work,8:F1} ms  gc {g.Gc,8:F1} ms  alloc {g.Alloc / (1024.0 * 1024.0),8:F1} MiB  of which ApplyOp {g.ApplyMs,8:F1} ms"));
            }

            // DBSPNET_PROFILE_VIEW=<view>[,<view>...]: every operator of each view, in
            // circuit order, so a view's whole chain (not just its top-30 members) can be read.
            foreach (var view in DbspNet.Core.Configuration.DbspNetSettings.Current.ProfileViews)
            {
                sb.AppendLine();
                sb.AppendLine("-- all operators of view '" + view + "' (circuit order) --");
                foreach (var op in operators.Where(o => o.Label == view).OrderBy(o => o.Index))
                {
                    sb.AppendLine(FormattableString.Invariant(
                        $"  [{op.Index,4}] {op.Name,-24} {op.CumulativeMs,8:F1} ms  alloc {op.AllocBytes / (1024.0 * 1024.0),8:F1} MiB  state={op.RetainedRows,-8} out={op.LastOutputRows,-6}"));
                }
            }

            // By operator KIND: sums time AND allocation across every operator of a
            // kind, so the ApplyOp (map/filter/project) tail's total share of the
            // batch pops out directly — the number the row-rep / columnar arc weighs.
            sb.AppendLine();
            sb.AppendLine("-- by operator kind (cumulative) --");
            var totalAlloc = operators.Sum(o => o.AllocBytes);
            var byKind = operators
                .GroupBy(o => o.Name)
                .Select(g => (Kind: g.Key, Count: g.Count(), Ms: g.Sum(o => o.CumulativeMs), Work: g.Sum(o => o.WorkMs), Gc: g.Sum(o => o.GcPauseMs), Alloc: g.Sum(o => o.AllocBytes)))
                .OrderByDescending(g => g.Alloc);
            foreach (var g in byKind)
            {
                var msShare = stepMs > 0 ? g.Ms / stepMs * 100.0 : 0.0;
                var allocShare = totalAlloc > 0 ? (double)g.Alloc / totalAlloc * 100.0 : 0.0;
                sb.AppendLine(FormattableString.Invariant(
                    $"  {g.Kind,-26} x{g.Count,-4} {g.Ms,8:F1} ms ({msShare,4:F1}%)  work {g.Work,8:F1} ms  gc {g.Gc,8:F1} ms  alloc {g.Alloc / (1024.0 * 1024.0),9:F1} MiB ({allocShare,4:F1}%)"));
            }

            if (perWorker is { Count: > 1 })
            {
                AppendWorkerBalance(sb, perWorker);
            }

            sb.AppendLine("===== END BATCH PROFILE =====");
            return sb.ToString();
        }

        // Where a parallel batch's step time sits per worker. An exchange's time includes
        // its barrier wait, so a worker with short busy time and long exchange time spent
        // the difference waiting on a straggler; the straggler's work is the critical path.
        private static void AppendWorkerBalance(StringBuilder sb, IReadOnlyList<IReadOnlyList<OperatorProfile>> perWorker)
        {
            static bool IsExchange(OperatorProfile o) => o.Name.Contains("Exchange", StringComparison.Ordinal);

            sb.AppendLine();
            sb.AppendLine("-- per worker (busy = non-exchange operators; exchange includes barrier wait; work = own work, ex-GC and ex-wait) --");
            for (var w = 0; w < perWorker.Count; w++)
            {
                var busy = perWorker[w].Where(o => !IsExchange(o)).Sum(o => o.CumulativeMs);
                var exchange = perWorker[w].Where(IsExchange).Sum(o => o.CumulativeMs);
                var work = perWorker[w].Sum(o => o.WorkMs);
                var gc = perWorker[w].Sum(o => o.GcPauseMs);
                sb.AppendLine(FormattableString.Invariant($"  worker {w,2}  busy {busy,9:F0} ms  exchange {exchange,9:F0} ms  work {work,9:F0} ms  gc {gc,7:F0} ms"));
            }

            sb.AppendLine();
            sb.AppendLine("-- most imbalanced non-exchange operators (own work ex-GC, by max-worker minus mean ms; top 20) --");
            var ops = perWorker[0].Count;
            var rows = new List<(OperatorProfile Op, double Max, double Mean, int At)>();
            for (var i = 0; i < ops; i++)
            {
                if (IsExchange(perWorker[0][i]))
                {
                    continue;
                }

                double max = 0, sum = 0;
                var at = 0;
                for (var w = 0; w < perWorker.Count; w++)
                {
                    var ms = i < perWorker[w].Count ? perWorker[w][i].WorkMs : 0;
                    sum += ms;
                    if (ms > max)
                    {
                        max = ms;
                        at = w;
                    }
                }

                rows.Add((perWorker[0][i], max, sum / perWorker.Count, at));
            }

            foreach (var (op, max, mean, at) in rows.OrderByDescending(r => r.Max - r.Mean).Take(20))
            {
                sb.AppendLine(FormattableString.Invariant(
                    $"  [{op.Index,4}] {op.Name,-24} max {max,8:F1} ms (worker {at,2})  mean {mean,8:F1} ms  {op.Label}"));
            }

            // Each exchange's barrier wait, summed over workers: the time workers spent there waiting for the
            // slowest one to publish. Received rows max/mean > 1 means the exchange's output is skewed (the
            // operators after it run longer on one worker); sent rows max/mean > 1 means its input was.
            // A GC pause during a wait counts as wait.
            var exchanges = new List<(OperatorProfile Op, double Wait, double Total, double GatherSkew, double SplitSkew, long Rows)>();
            for (var i = 0; i < ops; i++)
            {
                if (!IsExchange(perWorker[0][i]))
                {
                    continue;
                }

                double wait = 0, total = 0;
                long gMax = 0, gSum = 0, sMax = 0, sSum = 0;
                foreach (var worker in perWorker)
                {
                    if (i >= worker.Count)
                    {
                        continue;
                    }

                    var o = worker[i];
                    wait += o.WaitMs;
                    total += o.CumulativeMs;
                    gMax = Math.Max(gMax, o.GatherRows);
                    gSum += o.GatherRows;
                    sMax = Math.Max(sMax, o.SplitRows);
                    sSum += o.SplitRows;
                }

                static double Skew(long max, long sum, int n) => sum > 0 ? max * (double)n / sum : 1.0;
                exchanges.Add((perWorker[0][i], wait, total, Skew(gMax, gSum, perWorker.Count), Skew(sMax, sSum, perWorker.Count), gSum));
            }

            if (exchanges.Count > 0)
            {
                // DBSPNET_PROFILE_TOP=<n> lists more, as for the operator table.
                var top = DbspNet.Core.Configuration.DbspNetSettings.Current.ProfileTop;
                var allWait = exchanges.Sum(e => e.Wait);
                sb.AppendLine();
                sb.AppendLine(FormattableString.Invariant(
                    $"-- exchanges by barrier wait (summed over workers; all {exchanges.Count} exchanges wait {allWait:F0} ms of {exchanges.Sum(e => e.Total):F0} ms; top {top}) --"));
                foreach (var e in exchanges.OrderByDescending(e => e.Wait).Take(top))
                {
                    sb.AppendLine(FormattableString.Invariant(
                        $"  [{e.Op.Index,4}] {e.Op.Name,-22} wait {e.Wait,8:F0} ms ({(allWait > 0 ? e.Wait / allWait * 100 : 0),4:F1}%)  of {e.Total,8:F0} ms  rows {e.Rows,9}  recv max/mean {e.GatherSkew,5:F2}  sent max/mean {e.SplitSkew,5:F2}  {e.Op.Label}"));
                }

                AppendExchangePhases(sb, exchanges.Select(e => (e.Op, e.Rows)).ToList(), perWorker, top);
            }
        }

        // Each exchange's cost by sub-phase (StepProfiler.XPhase), summed over workers, with the GC pause that
        // landed inside each phase taken out: map (the fused pre-step, timed per row only under
        // DBSPNET_PROFILE_XPHASE=1), split (partition + bucket, less map), wait, key (the gather's key projection,
        // per row, XPHASE only), add (the gather's index inserts, less key and build) and build (the final index).
        private static void AppendExchangePhases(
            StringBuilder sb,
            IReadOnlyList<(OperatorProfile Op, long Rows)> exchanges,
            IReadOnlyList<IReadOnlyList<OperatorProfile>> perWorker,
            int top)
        {
            const int map = 0, split = 1, wait = 2, key = 3, gather = 4, build = 5;
            var rows = new List<(OperatorProfile Op, long Rows, PhaseCost[] P, double Gc)>();
            foreach (var (op0, n) in exchanges)
            {
                var sum = new PhaseCost[6];
                double gc = 0;
                foreach (var worker in perWorker)
                {
                    if (op0.Index >= worker.Count)
                    {
                        continue;
                    }

                    var o = worker[op0.Index];
                    gc += o.GcPauseMs;
                    if (o.Phases is { } ph)
                    {
                        for (var p = 0; p < sum.Length && p < ph.Count; p++)
                        {
                            sum[p] += ph[p];
                        }
                    }
                }

                // Nested phases: report split less map, gather less key and build.
                sum[split] = new PhaseCost(sum[split].Ms - sum[map].Ms, sum[split].AllocBytes - sum[map].AllocBytes, sum[split].GcPauseMs - sum[map].GcPauseMs);
                var nested = sum[key] + sum[build];
                sum[gather] = new PhaseCost(sum[gather].Ms - nested.Ms, sum[gather].AllocBytes - nested.AllocBytes, sum[gather].GcPauseMs - nested.GcPauseMs);
                rows.Add((op0, n, sum, gc));
            }

            static double ExGc(PhaseCost c) => c.Ms - c.GcPauseMs;
            static double Own(PhaseCost[] p) => ExGc(p[map]) + ExGc(p[split]) + ExGc(p[key]) + ExGc(p[gather]) + ExGc(p[build]);
            static double Mib(long b) => b / 1048576.0;
            static string Cell(PhaseCost c) => FormattableString.Invariant($"{ExGc(c),7:F0}/{Mib(c.AllocBytes),6:F0}");

            sb.AppendLine();
            sb.AppendLine("-- exchange phases (summed over workers; ms ex-GC / MiB; own = all but wait; gc = pause inside the op) --");
            sb.AppendLine("  kind                     n     own ms  alloc MiB   gc ms |    map      |   split     |    wait     |    key      |    add      |   build");
            foreach (var g in rows.GroupBy(r => r.Op.Name).OrderByDescending(g => g.Sum(r => Own(r.P))))
            {
                var t = new PhaseCost[6];
                foreach (var r in g)
                {
                    for (var p = 0; p < 6; p++)
                    {
                        t[p] += r.P[p];
                    }
                }

                sb.AppendLine(FormattableString.Invariant(
                    $"  {g.Key,-22} {g.Count(),3} {Own(t),10:F0} {Mib(t.Sum(c => c.AllocBytes)),10:F0} {g.Sum(r => r.Gc),7:F0} | {Cell(t[map])} | {Cell(t[split])} | {Cell(t[wait])} | {Cell(t[key])} | {Cell(t[gather])} | {Cell(t[build])}"));
            }

            sb.AppendLine(FormattableString.Invariant($"  by own ms ex-GC (top {top}):"));
            foreach (var r in rows.OrderByDescending(r => Own(r.P)).Take(top))
            {
                sb.AppendLine(FormattableString.Invariant(
                    $"  [{r.Op.Index,4}] {r.Op.Name,-20} own {Own(r.P),7:F0} alloc {Mib(r.P.Sum(c => c.AllocBytes)),6:F0} gc {r.Gc,6:F0} rows {r.Rows,9} | {Cell(r.P[map])} | {Cell(r.P[split])} | {Cell(r.P[wait])} | {Cell(r.P[key])} | {Cell(r.P[gather])} | {Cell(r.P[build])}  {r.Op.Label}"));
            }
        }

        private static void AppendPhase(StringBuilder sb, string label, double ms, long totalTicks)
        {
            var share = totalTicks > 0 ? ms / (totalTicks * MsPerTick) * 100.0 : 0.0;
            sb.AppendLine(FormattableString.Invariant($"  {label,-22} {ms,9:F0} ms ({share,4:F1}%)"));
        }

        public sealed class PhaseAcc
        {
            public long ReadTicks;
            public long PushTicks;
            public long Rows;

            public void Add(long readTicks, long pushTicks, long rows)
            {
                ReadTicks += readTicks;
                PushTicks += pushTicks;
                Rows += rows;
            }
        }
    }
}
