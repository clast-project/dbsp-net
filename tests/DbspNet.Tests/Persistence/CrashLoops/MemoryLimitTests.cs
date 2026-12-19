// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using DbspNet.Core.Circuit;

namespace DbspNet.Tests.Persistence.CrashLoops;

/// <summary>
/// Real out-of-memory in a child process under <c>DOTNET_GCHeapHardLimit</c> (docs/design-memory-limits.md,
/// D8 "Managed (a)", and §6.5): no injected exception, the GC itself refuses an allocation. Each test runs
/// <see cref="MemoryWorkload"/> in a shape that makes one phase need far more memory than anything the child
/// does before it, under a heap limit between the two, so the out-of-memory lands in that phase: a step
/// (serial and W=2), a checkpoint, a restore. Each launch is held to: a
/// <see cref="DbspMemoryBudgetException"/> of that phase naming an operator, the runner poisoned; then a
/// fresh child under a larger limit restores and finishes, and its views equal the uninterrupted run.
/// </summary>
/// <remarks>
/// Every limit here is sized for the 16 GiB CI runner (and fits the 64 GiB Mac); none is advice. The window
/// each sits in was measured on the M4 (arm64) and confirmed on both CI arches (§6.5). Restore and checkpoint
/// use the stream layout: the run layout restores lazily (a restore reads almost nothing), and writes only
/// what changed since the last checkpoint.
/// </remarks>
[Trait("Category", "MemoryLimits")]
public sealed class MemoryLimitTests
{
    /// <summary>The step shape fails inside the skewed step from 24 to 512 MiB, and finishes at 768.</summary>
    internal const int StepLimitMiB = 128;

    /// <summary>The checkpoint shape fails in its one snapshot from 152 to 256 MiB.</summary>
    internal const int CheckpointLimitMiB = 200;

    /// <summary>The restore shape fails in its restore from 96 to 384 MiB, and finishes at 512.</summary>
    internal const int RestoreLimitMiB = 192;

    /// <summary>Room to finish every shape (the larger limit a recovery runs under).</summary>
    internal const int RecoveryLimitMiB = 1536;

    private static readonly CrashConfig RunsSerial = new("memory, serial runs, snapshot every batch");
    private static readonly CrashConfig RunsParallel = new("memory, parallel runs, snapshot every batch", Workers: 2);
    private static readonly CrashConfig StreamJournal = new("memory, serial stream, journal + snapshot every 20", Runs: false, Journal: true, SnapshotEvery: 20);
    private static readonly CrashConfig StreamSerial = new("memory, serial stream, snapshot every batch", Runs: false);

    /// <summary>The skewed batch's join runs out of memory in the step; a larger limit finishes it.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task Step_RealOutOfMemory_IsTheBudgetError_Poisons_ThenRecoversUnderALargerLimit(int workers)
    {
        using var h = new CrashHarness(workers == 1 ? RunsSerial : RunsParallel, CrashLoopTests.PrSeed, batches: 3, memory: "step");
        var failed = await h.RunAsync(h.Spec(s => s with { HeapLimitMiB = StepLimitMiB, ExpectBudget = true }));
        AssertBudget(h, failed, MemoryBudgetPhase.Step, "out of memory in operator ", workers);
        Assert.Equal([2L], failed.Committed); // the first batch fits; the skewed one does not

        await FinishUnderALargerLimitAsync(h);
    }

    /// <summary>The first snapshot, of a state built over twenty journaled batches, runs out of memory. The
    /// recovery runs on to the next snapshot (batch 40), which prunes the failed one's files: a journal commit
    /// prunes nothing, so until then <c>verify</c> reports them as uncommitted snapshot directories.</summary>
    [Fact]
    public async Task Checkpoint_RealOutOfMemory_IsTheBudgetError_Poisons_ThenRecoversUnderALargerLimit()
    {
        using var h = new CrashHarness(StreamJournal, CrashLoopTests.PrSeed, batches: 41, memory: "checkpoint");
        var failed = await h.RunAsync(h.Spec(s => s with { HeapLimitMiB = CheckpointLimitMiB, ExpectBudget = true }));
        AssertBudget(h, failed, MemoryBudgetPhase.Checkpoint, "out of memory saving operator ", workers: 1);
        Assert.Equal(19, failed.Committed.Count()); // every batch before the snapshot's journaled

        await FinishUnderALargerLimitAsync(h);
    }

    /// <summary>A state committed under room to spare runs out of memory restoring under a smaller limit.</summary>
    [Fact]
    public async Task Restore_RealOutOfMemory_IsTheBudgetError_Poisons_ThenRecoversUnderALargerLimit()
    {
        using var h = new CrashHarness(StreamSerial, CrashLoopTests.PrSeed, batches: 3, memory: "restore");
        var first = await h.RunAsync(h.Spec(s => s with { HeapLimitMiB = RecoveryLimitMiB, StopAfter = 1 }));
        Assert.Equal([2L], first.Committed);

        var failed = await h.RunAsync(h.Spec(s => s with { HeapLimitMiB = RestoreLimitMiB, ExpectBudget = true }));
        AssertBudget(h, failed, MemoryBudgetPhase.Restore, "out of memory loading operator ", workers: 1);
        Assert.Null(failed.Restored);

        await FinishUnderALargerLimitAsync(h);
    }

    /// <summary>
    /// The launch ended in a budget error of <paramref name="phase"/>: the runner poisoned, the original
    /// out-of-memory inside, every worker's position reported, one of them at a named operator where it ran
    /// out of memory (<paramref name="where"/>, as the message words it) or, for a step, all of them done (the
    /// runner's accumulation after the step), the top operators listed, and the recovery advice (D6) in the
    /// message.
    /// </summary>
    private static int Occurrences(string text, string what)
    {
        var n = 0;
        for (var i = text.IndexOf(what, StringComparison.Ordinal); i >= 0; i = text.IndexOf(what, i + what.Length, StringComparison.Ordinal))
        {
            n++;
        }

        return n;
    }

    private static void AssertBudget(CrashHarness h, Launch launch, MemoryBudgetPhase phase, string where, int workers)
    {
        Assert.True(launch.ExitCode == CrashChild.ExitBudget && launch.Budget is not null, $"expected a {phase} budget error\n{h.Log}");
        var fields = launch.Budget!.Split(' ');
        Assert.True(fields[1] == phase.ToString(), $"expected phase {phase}, got {fields[1]}\n{h.Log}");
        Assert.Contains("poisoned=True", fields);
        Assert.Contains("inner=OutOfMemoryException", fields);

        var positions = fields.Single(f => f.StartsWith("workers=", StringComparison.Ordinal))["workers=".Length..]
            .Split(',', StringSplitOptions.RemoveEmptyEntries).Select(p => p.Split(':')).ToList();
        Assert.Equal(workers, positions.Count);
        Assert.NotEqual("top=", fields.Single(f => f.StartsWith("top=", StringComparison.Ordinal)));
        var message = launch.BudgetMessage!;

        // A step's out-of-memory strikes inside a worker's operator, or, with every worker done, in the runner's
        // accumulation of the step's output changes, which the runner maps to Step (§6.1's ProgramRunner row):
        // seen once on arm64 CI at W=2. Then no operator was in flight, and the report says so.
        var afterTheStep = phase == MemoryBudgetPhase.Step && positions.All(p => p[1] == "-1" && p[4] == "AtDone");
        if (afterTheStep)
        {
            Assert.Equal(workers, Occurrences(message, "finished its part"));
        }
        else
        {
            Assert.Contains(positions, p => int.Parse(p[1], CultureInfo.InvariantCulture) >= 0 && p[2].Length > 0);
            Assert.Contains(where, message, StringComparison.Ordinal);
        }

        Assert.Contains("Largest operators by resident bytes", message, StringComparison.Ordinal);
        Assert.Contains("POST /recover", message, StringComparison.Ordinal);
    }

    /// <summary>A fresh child under <see cref="RecoveryLimitMiB"/> restores the last commit and finishes; its
    /// views must equal the uninterrupted run's, and the store must verify.</summary>
    private static async Task FinishUnderALargerLimitAsync(CrashHarness h)
    {
        var last = await h.RunAsync(h.Spec(s => s with { HeapLimitMiB = RecoveryLimitMiB }));
        Assert.True(last.Done, $"the recovery under {RecoveryLimitMiB} MiB did not finish\n{h.Log}");
        await h.CheckFinishedAsync();
    }
}
