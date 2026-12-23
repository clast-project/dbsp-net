// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using Schema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Connectors.Abstractions;

/// <summary>How an <see cref="IOutputConnector"/> writes results.</summary>
public enum OutputMode
{
    /// <summary>Replace the sink's contents with the full current view each tick
    /// (materialized / full-state). Naturally idempotent, so exactly-once needs
    /// nothing extra — the ivm-bench path. Requires the query to be compiled with
    /// <c>StoredOutput</c>.</summary>
    Truncate,

    /// <summary>Append each batch's net change as insert/delete rows (a changelog), one row
    /// per changed copy. Exactly-once across a crash when the sink records the batch ids it
    /// has committed (<see cref="IOutputConnector.ResumeChangelogAsync"/>); the runner journals
    /// every batch before writing it so a restart can tell which changes a sink already holds.
    /// Supported by <c>ProgramRunner</c>.</summary>
    Changelog,

    /// <summary>Keep the sink equal to the current view, like <see cref="Truncate"/>, but
    /// write only each batch's net change: rows whose multiplicity fell are deleted where
    /// they sit, new copies appended (<see cref="IOutputConnector.ApplyChangesAsync"/>). The
    /// sink is truncated once, at its first write in a process, which then carries the
    /// whole current view. Feldera's Delta "truncate" mode works the same way.</summary>
    Incremental,
}

/// <summary>
/// A result sink. The runner binds it to the view's schema once, then hands it each
/// batch's output — the full view (<see cref="OutputMode.Truncate"/>), the net change
/// (<see cref="OutputMode.Incremental"/>), or the change rows
/// (<see cref="OutputMode.Changelog"/>). The engine tick the batch ends at is passed as the
/// batch id: ids increase, and a changelog sink records them to dedup a batch it already holds.
/// </summary>
public interface IOutputConnector : IAsyncDisposable
{
    /// <summary>The view name this sink materialises (for diagnostics / binding).</summary>
    string ViewName { get; }

    /// <summary>Which write shape this sink uses.</summary>
    OutputMode Mode { get; }

    /// <summary>Bind the sink to the view's output schema (from
    /// <c>CompiledQuery.OutputSchema</c>) — called once before any write.</summary>
    ValueTask BindSchemaAsync(Schema viewSchema, CancellationToken cancellationToken);

    /// <summary>Replace the sink's contents with the full current <paramref name="view"/>
    /// (Truncate mode). <paramref name="weights"/>[i] is row i's multiplicity.</summary>
    ValueTask WriteViewAsync(RecordBatch view, long[] weights, long tick, CancellationToken cancellationToken);

    /// <summary>
    /// Append a batch's change rows (Changelog mode): row i of <paramref name="delta"/> is one
    /// changed copy, <paramref name="weights"/>[i] is <c>+1</c> (insert) or <c>-1</c> (delete).
    /// <paramref name="tick"/> is the batch id, the engine tick the batch ends at. A sink that
    /// records batch ids commits the rows and the id together, and ignores a batch whose id it
    /// already holds.
    /// </summary>
    ValueTask WriteDeltaAsync(RecordBatch delta, long[] weights, long tick, CancellationToken cancellationToken);

    /// <summary>
    /// Changelog mode: called once per process, before the first <see cref="WriteDeltaAsync"/>.
    /// With <paramref name="fresh"/> the engine starts from nothing (no checkpoint, no journal),
    /// so the sink drops whatever an earlier run wrote and returns 0. Otherwise it keeps its
    /// contents and returns the id of the last batch it holds: the runner then writes only the
    /// changes of later ticks. The default returns 0, "holds nothing": a sink that records no
    /// batch ids gets every replayed change again (at-least-once).
    /// </summary>
    ValueTask<long> ResumeChangelogAsync(bool fresh, CancellationToken cancellationToken) => ValueTask.FromResult(0L);

    /// <summary>
    /// Apply a batch's net change to a sink holding the view (Incremental mode).
    /// <paramref name="inserts"/> has one row per added copy, and
    /// <paramref name="insertKeys"/>[i] is row i's equality key (equal rows have equal keys).
    /// <paramref name="deletes"/> names rows to remove by key and copy count. On the
    /// connector's first call in a process the sink is truncated first, and
    /// <paramref name="inserts"/> is the whole current view. A call that throws leaves the sink
    /// unknown: the connector treats its next call as a first one again (truncate, then the whole
    /// view), and the runner makes that call with the whole view (docs/design-robustness.md, Phase 3).
    /// </summary>
    ValueTask ApplyChangesAsync(
        RecordBatch inserts,
        IReadOnlyList<object> insertKeys,
        IReadOnlyList<(object Key, long Count)> deletes,
        long tick,
        CancellationToken cancellationToken) =>
        throw new NotSupportedException($"{GetType().Name} does not support OutputMode.Incremental.");

    /// <summary>
    /// Forget what this process has written, because the engine is starting over from its last
    /// checkpoint (<c>ProgramRunner.RecoverAsync</c>): an Incremental sink's next write is a first
    /// one again (truncate, then the whole view). Truncate sinks are rewritten whole anyway, and a
    /// Changelog sink is asked again with <see cref="ResumeChangelogAsync"/>, so for those the default
    /// does nothing. An Incremental connector must implement it: the default throws for one, so a
    /// recovery fails loudly rather than send the whole view to a sink that applies it as a change.
    /// </summary>
    ValueTask ResetAsync(CancellationToken cancellationToken) => Mode == OutputMode.Incremental
        ? throw new NotSupportedException(
            $"{GetType().Name} is an Incremental connector without ResetAsync, so a recovery cannot make its next write a " +
            "first one: implement ResetAsync, or create a new runner (a new process's first write truncates the sink)")
        : ValueTask.CompletedTask;
}

/// <summary>
/// An incremental sink that takes a full write as Arrow batches built from the view's blocks, with
/// the rows' block entries as their keys (docs/design-bounded-memory.md §3h): nothing is decoded
/// into rows. The write is streamed, one batch at a time, so it holds one batch whatever the
/// view's size (issue #71). Internal: the entries are the engine's blocks.
/// </summary>
internal interface IBlockOutputConnector
{
    /// <summary>
    /// Starts a first incremental write, whatever the connector wrote before in this process: the sink is
    /// truncated, and the whole view follows as batches (<see cref="IViewWriteSession.AddAsync"/>). Nothing
    /// is visible until <see cref="IViewWriteSession.CompleteAsync"/> commits the truncate and every batch at
    /// once. Null, with nothing staged, when the sink cannot take a streamed write (a Delta table with
    /// identity columns, say): the caller writes the view by rows (<see cref="IOutputConnector.ApplyChangesAsync"/>),
    /// which the connector takes as a first write.
    /// </summary>
    ValueTask<IViewWriteSession?> BeginViewAsync(long tick, CancellationToken cancellationToken);
}

/// <summary>
/// A streamed full write (<see cref="IBlockOutputConnector.BeginViewAsync"/>). Disposed without
/// <see cref="CompleteAsync"/>, or after any call failed, it is abandoned: nothing is committed, what it
/// wrote is deleted, and the connector's next write is a first one again.
/// </summary>
internal interface IViewWriteSession : IAsyncDisposable
{
    /// <summary>The next batch of the view: entry i of <paramref name="keys"/> is row i of
    /// <paramref name="batch"/>. Neither is read after this returns, so the caller may reuse their
    /// buffers.</summary>
    ValueTask AddAsync(RecordBatch batch, DbspNet.Persistence.Blocks.ViewEntries keys, CancellationToken cancellationToken);

    /// <summary>Commits the truncate and every batch, as one version of the sink.</summary>
    ValueTask CompleteAsync(CancellationToken cancellationToken);
}
