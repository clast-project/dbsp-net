// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

/// <summary>
/// Something a worker waits at: what the hang watch, the pressure relief and the fault injection need to know of a wait,
/// whatever ends it (docs/design-distributed.md, D5 and D10). <see cref="BarrierWait"/> is the only one in a single process; a
/// group of a cluster waits for the completions of an exchange (<see cref="GroupExchange{TBatch}"/>).
/// </summary>
/// <remarks>One object per place: the deadlock rule compares them by reference.</remarks>
internal abstract class WaitPoint
{
    /// <summary>Moves when the waiters are released, never back: a worker recorded in an earlier phase is no longer
    /// waiting, even if its thread has not run yet.</summary>
    /// <remarks><see cref="WorkerProgress.EnterWait(WorkerState, WaitPoint)"/> records the phase on arrival. A barrier cannot
    /// move on without the worker that arrives; a point that can (its rows may all have come already) must not let that
    /// worker be recorded in the phase that ended its wait, or the deadlock rule takes it for a waiter: its worker names the phase
    /// it waits in (<see cref="WorkerProgress.EnterWait(WorkerState, WaitPoint, long)"/>).</remarks>
    internal abstract long Phase { get; }

    /// <summary>
    /// Whether something outside this circuit's workers can still end the wait (another process's rows). The circuit
    /// then cannot tell a deadlock from a slow peer, and leaves the verdict to the control plane. During one wait it may
    /// go from true to false, never back.
    /// </summary>
    internal virtual bool EndsFromOutside => false;

    /// <summary>Arrive, and wait to be released. The abort throws <see cref="OperationCanceledException"/>.</summary>
    internal abstract void Wait(CancellationToken abort);

    /// <summary>As <see cref="Wait(CancellationToken)"/>, for at most <paramref name="milliseconds"/>; false when they ran
    /// out. The next call is then the same wait.</summary>
    internal abstract bool Wait(int milliseconds, CancellationToken abort);
}

/// <summary>A wait at a <see cref="Barrier"/>, which the workers of one process end among themselves.</summary>
internal sealed class BarrierWait(Barrier barrier) : WaitPoint
{
    internal override long Phase => barrier.CurrentPhaseNumber;

    internal override void Wait(CancellationToken abort) => barrier.SignalAndWait(abort);

    // A timed-out SignalAndWait withdraws its signal, so the retry is the same rendezvous.
    internal override bool Wait(int milliseconds, CancellationToken abort) => barrier.SignalAndWait(milliseconds, abort);
}
