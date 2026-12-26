// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using DbspNet.Arrow;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Connectors.Abstractions;

/// <summary>
/// What <see cref="ProgramRunner"/> needs from a compiled program, whichever kind it is: the
/// serial <see cref="CompiledProgram"/> (one circuit) or the data-parallel
/// <see cref="ParallelCompiledProgram"/> (W replicas). The runner's batch semantics — drain
/// every version one tick at a time, then write each output once — are the same for both;
/// only ingest, step, output reads, profiling and checkpointing differ, and they differ
/// here rather than in a forked runner.
/// </summary>
internal abstract class RunnerProgram
{
    public abstract long TickCount { get; }

    /// <summary>Checkpoint the program's state and <paramref name="offsets"/> into
    /// <paramref name="store"/> (an <see cref="ICheckpointStore"/> or an
    /// <see cref="IParallelCheckpointStore"/>, matching the program kind; the runner's typed
    /// constructors guarantee it).</summary>
    public abstract ValueTask SaveCheckpointAsync(
        object store, IReadOnlyList<SourceCheckpoint> offsets, CancellationToken cancellationToken);

    /// <summary>Restore the program from <paramref name="store"/>; <c>null</c> on a fresh start.</summary>
    public abstract ValueTask<CheckpointState?> TryRestoreCheckpointAsync(object store, CancellationToken cancellationToken);

    public abstract bool TryGetInput(string table, out RunnerInput input);

    public abstract bool TryGetOutput(string view, out RunnerOutput output);

    public abstract void Step();

    /// <summary>True when the program reads the logical clock (a <c>NOW()</c> temporal filter).</summary>
    public abstract bool UsesClock { get; }

    /// <summary>The logical clock, <see cref="long.MinValue"/> until first advanced.</summary>
    public abstract long LogicalTime { get; }

    public abstract void AdvanceClock(long microsSinceEpoch);

    /// <summary>Every output view the program materialises (bound to a connector or not)
    /// and its current distinct-row count.</summary>
    public abstract IEnumerable<KeyValuePair<string, long>> ViewRowCounts();

    public abstract bool ProfileOperators { set; }

    public abstract void ResetOperatorProfile();

    public abstract IReadOnlyList<OperatorProfile> CollectOperatorProfile();

    /// <summary>Per-worker operator profiles of a parallel program; <c>null</c> when serial.</summary>
    public virtual IReadOnlyList<IReadOnlyList<OperatorProfile>>? CollectOperatorProfilePerWorker() => null;

    /// <summary>The state-attribution section (DBSPNET_STATE_ATTRIBUTION, serial programs only), or null.</summary>
    public virtual string? StateAttributionReport() => null;

    /// <summary>The program's ingest errors: its policy and counters (docs/design-data-errors.md).</summary>
    internal abstract IngestErrorSink IngestErrors { get; }

    /// <summary>Compiles the program again into fresh state (<c>ProgramRunner.RecoverAsync</c>), or
    /// null when it was not compiled from SQL. The function holds no reference to this program.</summary>
    public abstract Func<RunnerProgram>? Rebuilder { get; }

    /// <summary>The serial program, or null.</summary>
    public virtual CompiledProgram? SerialProgram => null;

    /// <summary>The data-parallel program, or null.</summary>
    public virtual ParallelCompiledProgram? ParallelProgram => null;

    /// <summary>An out-of-memory outside the circuit's own mapping: poison the program with the budget error
    /// and return it (null: even that could not be allocated; docs/design-memory-limits.md, D1).</summary>
    public abstract DbspMemoryBudgetException? BudgetExceeded(MemoryBudgetPhase phase, OutOfMemoryException oom);

    /// <summary>The stateful operators' resident-bytes estimates, largest first (D4).</summary>
    public abstract IReadOnlyList<OperatorMemory> CollectMemory();

    /// <summary>An out-of-memory while writing <paramref name="view"/>'s output: the budget error, which poisons
    /// nothing (docs/design-memory-limits.md §6.3); null if even that could not be allocated.</summary>
    public abstract DbspMemoryBudgetException? OutputBudgetExceeded(OutOfMemoryException oom, string view, long viewBytes, (int Batch, int Rows, long Bytes) writingBatch);

    /// <summary>The circuit's fault, once it has poisoned itself; otherwise null.</summary>
    public abstract Exception? CircuitFault { get; }

    /// <summary>Release the program's threads (a parallel program's workers); a no-op when serial.</summary>
    public virtual void Dispose()
    {
    }

    public static RunnerProgram Of(CompiledProgram program) => new Serial(program);

    public static RunnerProgram Of(ParallelCompiledProgram program) => new Parallel(program);

    private sealed class Serial(CompiledProgram program) : RunnerProgram
    {
        public override Func<RunnerProgram>? Rebuilder =>
            program.Rebuild is { } rebuild ? () => new Serial(rebuild()) : null;

        public override CompiledProgram SerialProgram => program;

        internal override IngestErrorSink IngestErrors => program.ErrorSink;

        public override long TickCount => program.Circuit.TickCount;

        public override DbspMemoryBudgetException? BudgetExceeded(MemoryBudgetPhase phase, OutOfMemoryException oom) =>
            program.Circuit.BudgetExceeded(phase, oom);

        public override IReadOnlyList<OperatorMemory> CollectMemory() => program.Circuit.CollectMemory();

        public override DbspMemoryBudgetException? OutputBudgetExceeded(
            OutOfMemoryException oom, string view, long viewBytes, (int Batch, int Rows, long Bytes) writingBatch) =>
            program.Circuit.OutputBudgetExceeded(oom, view, viewBytes, writingBatch);

        public override Exception? CircuitFault => program.Circuit.Fault;

        public override ValueTask SaveCheckpointAsync(
            object store, IReadOnlyList<SourceCheckpoint> offsets, CancellationToken cancellationToken) =>
            ((ICheckpointStore)store).SaveAsync(program.Circuit, offsets, cancellationToken);

        public override ValueTask<CheckpointState?> TryRestoreCheckpointAsync(object store, CancellationToken cancellationToken) =>
            ((ICheckpointStore)store).TryRestoreAsync(program.Circuit, cancellationToken);

        public override bool TryGetInput(string table, out RunnerInput input)
        {
            input = program.Inputs.TryGetValue(table, out var t) ? new SerialInput(t) : null!;
            return input is not null;
        }

        public override bool TryGetOutput(string view, out RunnerOutput output)
        {
            output = program.Outputs.TryGetValue(view, out var o) ? new SerialOutput(o) : null!;
            return output is not null;
        }

        public override void Step() => program.Step();

        public override bool UsesClock => program.UsesClock;

        public override long LogicalTime => program.LogicalTime;

        public override void AdvanceClock(long microsSinceEpoch) => program.AdvanceClock(microsSinceEpoch);

        public override IEnumerable<KeyValuePair<string, long>> ViewRowCounts() =>
            program.Outputs.Select(kv => KeyValuePair.Create(kv.Key, kv.Value.RowCount));

        public override bool ProfileOperators
        {
            set => program.Circuit.ProfileOperators = value;
        }

        public override void ResetOperatorProfile() => program.Circuit.ResetOperatorProfile();

        public override IReadOnlyList<OperatorProfile> CollectOperatorProfile() =>
            program.Circuit.CollectOperatorProfile();

        public override string? StateAttributionReport() =>
            StateAttribution.Enabled ? StateAttribution.Report(program.Circuit) : null;
    }

    private sealed class Parallel(ParallelCompiledProgram program) : RunnerProgram
    {
        public override Func<RunnerProgram>? Rebuilder =>
            program.Rebuild is { } rebuild ? () => new Parallel(rebuild()) : null;

        public override ParallelCompiledProgram ParallelProgram => program;

        internal override IngestErrorSink IngestErrors => program.ErrorSink;

        public override void Dispose() => program.Dispose();

        public override long TickCount => program.Circuit.TickCount;

        public override DbspMemoryBudgetException? BudgetExceeded(MemoryBudgetPhase phase, OutOfMemoryException oom) =>
            program.Circuit.BudgetExceeded(phase, oom);

        public override IReadOnlyList<OperatorMemory> CollectMemory() => program.Circuit.CollectMemory();

        public override DbspMemoryBudgetException? OutputBudgetExceeded(
            OutOfMemoryException oom, string view, long viewBytes, (int Batch, int Rows, long Bytes) writingBatch) =>
            program.Circuit.OutputBudgetExceeded(oom, view, viewBytes, writingBatch);

        public override Exception? CircuitFault => program.Circuit.Fault;

        public override ValueTask SaveCheckpointAsync(
            object store, IReadOnlyList<SourceCheckpoint> offsets, CancellationToken cancellationToken) =>
            ((IParallelCheckpointStore)store).SaveAsync(program.Circuit, offsets, cancellationToken);

        public override ValueTask<CheckpointState?> TryRestoreCheckpointAsync(object store, CancellationToken cancellationToken) =>
            ((IParallelCheckpointStore)store).TryRestoreAsync(program.Circuit, cancellationToken);

        public override bool TryGetInput(string table, out RunnerInput input)
        {
            input = program.Inputs.TryGetValue(table, out var t) ? new ShardedInput(t) : null!;
            return input is not null;
        }

        public override bool TryGetOutput(string view, out RunnerOutput output)
        {
            output = program.Outputs.TryGetValue(view, out var o) ? new ParallelOutput(o) : null!;
            return output is not null;
        }

        public override void Step() => program.Step();

        public override bool UsesClock => program.UsesClock;

        public override long LogicalTime => program.LogicalTime;

        public override void AdvanceClock(long microsSinceEpoch) => program.AdvanceClock(microsSinceEpoch);

        // Kept current per tick from the deltas once first read (ParallelProgramOutput.RowCount),
        // not formed from the W replica integrals on every read.
        public override IEnumerable<KeyValuePair<string, long>> ViewRowCounts() =>
            program.Outputs.Select(kv => KeyValuePair.Create(kv.Key, kv.Value.RowCount));

        public override bool ProfileOperators
        {
            set => program.Circuit.ProfileOperators = value;
        }

        public override void ResetOperatorProfile() => program.Circuit.ResetOperatorProfile();

        public override IReadOnlyList<OperatorProfile> CollectOperatorProfile() =>
            program.Circuit.CollectOperatorProfile();

        public override IReadOnlyList<IReadOnlyList<OperatorProfile>> CollectOperatorProfilePerWorker() =>
            program.Circuit.CollectOperatorProfilePerWorker();
    }

    private sealed class SerialInput(TableInput table) : RunnerInput
    {
        public override SqlSchema Schema => table.Schema;

        public override string Name => table.Name;

        public override void PushArrow(VersionBatch batch) =>
            DbspNet.Arrow.ArrowExtensions.PushArrow(table, batch.Batch, batch.Weights, batch.WeightErrors);

        public override void DiscardQueued() => table.DiscardQueued();

        internal override IngestSource? Source
        {
            set => table.Source = value;
        }
    }

    private sealed class ShardedInput(ShardedTableInput table) : RunnerInput
    {
        public override SqlSchema Schema => table.Schema;

        public override string Name => table.Name;

        public override void PushArrow(VersionBatch batch) =>
            DbspNet.Arrow.ArrowExtensions.PushArrow(table, batch.Batch, batch.Weights, batch.WeightErrors);

        public override void DiscardQueued() => table.DiscardQueued();

        internal override IngestSource? Source
        {
            set => table.Source = value;
        }
    }

    private sealed class SerialOutput(ProgramOutput output) : RunnerOutput
    {
        public override SqlSchema Schema => output.Schema;

        public override ZSet<StructuralRow, Z64> CurrentView => output.CurrentView;

        public override ZSet<StructuralRow, Z64> LastDelta => output.View.LastDelta;

        public override IEnumerable<KeyValuePair<StructuralRow, Z64>> EnumerateView() => output.View.EnumerateCurrent();

        internal override IReadOnlyList<DbspNet.Core.Operators.Stateful.Blocks.BlockedIndexedTrace>? ViewTraces =>
            output.View.ViewTrace is { } trace ? [trace] : null;

        internal override long ViewBytes => output.View.Memory.TotalBytes;
    }

    private sealed class ParallelOutput(ParallelProgramOutput output) : RunnerOutput
    {
        public override SqlSchema Schema => output.Schema;

        // The sum of the W per-replica integrals (cached per tick).
        public override ZSet<StructuralRow, Z64> CurrentView => output.CurrentView;

        // The last tick's delta gathered (Z-set sum) across the replicas — the same
        // Z-set the serial program's in-circuit integral was fed that tick.
        public override ZSet<StructuralRow, Z64> LastDelta => output.CurrentDelta;

        public override IEnumerable<KeyValuePair<StructuralRow, Z64>> EnumerateView() => output.EnumerateView();

        internal override IReadOnlyList<DbspNet.Core.Operators.Stateful.Blocks.BlockedIndexedTrace>? ViewTraces => output.ShardTraces;

        internal override IReadOnlyList<IEnumerable<KeyValuePair<StructuralRow, Z64>>> EnumerateShards() => output.ShardViews;

        internal override IReadOnlyList<IEnumerable<KeyValuePair<StructuralRow, Z64>>>? EnumerateShardsInHashOrder() => output.ShardViewsInHashOrder;

        internal override long ViewBytes => output.TotalBytes;
    }
}

/// <summary>One source table of a <see cref="RunnerProgram"/>.</summary>
internal abstract class RunnerInput
{
    public abstract SqlSchema Schema { get; }

    /// <summary>The table's name.</summary>
    public abstract string Name { get; }

    /// <summary>Push one batch of a version: its rows, weights, and the weights its connector found
    /// malformed. Under quarantine its bad rows go to <c>error_view</c> (docs/design-data-errors.md).</summary>
    public abstract void PushArrow(VersionBatch batch);

    /// <summary>Drop every push queued since the last step: a version rejected after its first
    /// batches were pushed leaves the program as it was.</summary>
    public abstract void DiscardQueued();

    /// <summary>The version being pushed, for its error rows' metadata; null between versions.</summary>
    internal abstract IngestSource? Source { set; }
}

/// <summary>One output view of a <see cref="RunnerProgram"/>: the full current view and
/// the change the last tick applied to it.</summary>
internal abstract class RunnerOutput
{
    public abstract SqlSchema Schema { get; }

    public abstract ZSet<StructuralRow, Z64> CurrentView { get; }

    public abstract ZSet<StructuralRow, Z64> LastDelta { get; }

    /// <summary>Every row of the view, for a full write — streamed without reading a lazily
    /// restored view into memory where the program can (docs/design-durable-state.md §1f, increment 6).</summary>
    public virtual IEnumerable<KeyValuePair<StructuralRow, Z64>> EnumerateView() => CurrentView;

    /// <summary>Every row of the view as one enumeration per worker, not summed across them (a full write by rows,
    /// issue #71): a row may come from several, with counts that sum.</summary>
    internal virtual IReadOnlyList<IEnumerable<KeyValuePair<StructuralRow, Z64>>> EnumerateShards() => [EnumerateView()];

    /// <summary>As <see cref="EnumerateShards"/>, but each worker's rows in ascending hash order, each row once, so a
    /// full write by rows sums equal rows across the workers (issue #150). Null when some worker cannot be read so
    /// (a view not held as blocks, or one a GC floor or a long overflow keeps from streaming), and for one worker,
    /// which needs no sum.</summary>
    internal virtual IReadOnlyList<IEnumerable<KeyValuePair<StructuralRow, Z64>>>? EnumerateShardsInHashOrder() => null;

    /// <summary>Each worker's view held as blocks, when every one is (docs/design-bounded-memory.md
    /// §3h): a full write builds its Arrow from them. Null otherwise.</summary>
    internal virtual IReadOnlyList<DbspNet.Core.Operators.Stateful.Blocks.BlockedIndexedTrace>? ViewTraces => null;

    /// <summary>The view's bytes from the D4 estimate (docs/design-memory-limits.md), in memory or spilled, summed
    /// over a parallel program's workers: what a full write's output is sized from (D2) and what an output-write
    /// budget error names. Spilled bytes count: a full write loads every block. From counts, never
    /// <c>RetainedRows</c>; allocates nothing. Read between steps.</summary>
    internal abstract long ViewBytes { get; }
}
