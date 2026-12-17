// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// An operator's own work in the batch profile: its step time less the GC pause that landed inside it
// and, for an exchange, less its barrier wait (docs/design-tpcdi-batch1.md §6b). A GC pause stops every
// worker and is charged to whatever operator each one was in, so ranking by raw step time ranks GC.
using DbspNet.Core.Circuit;

namespace DbspNet.Tests.Observability;

public class OperatorProfileWorkTests
{
    [Fact]
    public void Work_TakesOutTheGcPause()
    {
        var op = new OperatorProfile(0, "ApplyOp", CumulativeMs: 100, RetainedRows: -1, LastOutputRows: -1, GcPauseMs: 25);
        Assert.Equal(75, op.ExGcMs);
        Assert.Equal(75, op.WorkMs);
    }

    [Fact]
    public void ExchangeWork_TakesOutTheWaitOnce_EvenWhenAPauseLandedInTheWait()
    {
        // 100 ms in the exchange: 25 ms of GC pause, 10 of it during the 30 ms barrier wait.
        // Own work = 100 − 25 − (30 − 10) = 55.
        var phases = new PhaseCost[6];
        phases[(int)StepProfiler.XPhase.Wait] = new PhaseCost(30, 0, 10);
        var op = new OperatorProfile(0, "ExchangeOp", 100, -1, -1, WaitMs: 30, GcPauseMs: 25, Phases: phases);
        Assert.Equal(75, op.ExGcMs);
        Assert.Equal(55, op.WorkMs);
    }

    [Fact]
    public void ExchangeWork_WithoutPhases_UsesTheRecordedWait()
    {
        var op = new OperatorProfile(0, "ExchangeOp", 100, -1, -1, WaitMs: 30, GcPauseMs: 25);
        Assert.Equal(45, op.WorkMs);
    }

    [Fact]
    public void Work_IsNeverNegative()
    {
        var op = new OperatorProfile(0, "ApplyOp", 10, -1, -1, GcPauseMs: 20);
        Assert.Equal(0, op.ExGcMs);
        Assert.Equal(0, op.WorkMs);
    }

    /// <summary>A real circuit: the pause of a GC forced inside one operator's step is charged to that
    /// operator alone, and its own work excludes it.</summary>
    /// <remarks>The profiler reads the process-wide <see cref="GC.GetTotalPauseDuration"/>, so a GC from
    /// another thread (a test running in parallel) is charged to whichever operator was stepping, as
    /// designed. The test therefore judges only a step in which the forced GC was the sole collection:
    /// <see cref="GC.CollectionCount"/>(0) counts every generation, so it moved by exactly one. A
    /// background GC already running cannot end inside the step's later operator, because the blocking
    /// gen2 forced in the earlier operator waits for it to finish (#51).</remarks>
    [Fact]
    public void AForcedGc_IsChargedToTheOperatorItRanIn()
    {
        InputHandle<int>? input = null;
        var c = RootCircuit.Build(b =>
        {
            var (h, s) = b.Input<int>(0, (x, y) => x + y);
            input = h;
            var collected = b.Apply(s, x =>
            {
                GC.Collect(2, GCCollectionMode.Forced, blocking: true);
                return x;
            });
            b.Output(b.Apply(collected, x => x + 1));
        });
        c.ProfileOperators = true;
        c.Step(); // the first profiled step allocates the profiler's arrays

        const int Attempts = 200;
        for (var i = 0; i < Attempts; i++)
        {
            c.ResetOperatorProfile();
            input!.Push(i);
            var (gcs, gen2s) = (GC.CollectionCount(0), GC.CollectionCount(2));
            c.Step();
            if (GC.CollectionCount(0) - gcs != 1 || GC.CollectionCount(2) - gen2s != 1)
            {
                continue; // another thread's GC landed in this step: its pause says nothing here
            }

            var profile = c.CollectOperatorProfile();
            var applies = profile.Where(o => o.Name == "ApplyOp").OrderBy(o => o.Index).ToList();
            Assert.Equal(2, applies.Count);
            var (forcing, after) = (applies[0], applies[1]);

            Assert.True(forcing.GcPauseMs > 0, "the forced GC's pause was not charged to the operator that forced it");
            Assert.Equal(forcing.CumulativeMs - forcing.GcPauseMs, forcing.WorkMs, 6);
            Assert.True(forcing.WorkMs < forcing.CumulativeMs);
            Assert.Equal(0, after.GcPauseMs);
            Assert.Equal(after.CumulativeMs, after.WorkMs, 6);
            return;
        }

        Assert.Fail($"another thread's GC landed in every one of {Attempts} steps");
    }
}
