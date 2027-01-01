// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// GcSurvival (docs/design-tpcdi-batch1.md §7): tracked objects' promotions out of gen0 and gen1, and
// deaths by the oldest generation reached, read back after induced GCs. The call sites (TraceBlock) are
// gated on DBSPNET_GC_SURVIVAL; Track and Poll themselves work whatever the gate, which is what this
// tests. Other tests may collect in parallel: every assertion holds however many extra GCs run.
using System.Runtime.CompilerServices;
using DbspNet.Core.Circuit;

namespace DbspNet.Tests.Observability;

public class GcSurvivalTests
{
    private sealed class Holder
    {
        public List<byte[]>? Arrays;
    }

    [Fact]
    public void Promotions_AndDeaths_AreChargedToTheirCategory()
    {
        var kept = GcSurvival.Category("test.kept");
        var dropped = GcSurvival.Category("test.dropped");
        Holder holder;

        // A GC from a parallel test between an allocation and its Track would start that object in
        // gen1 (rightly not counted as promoted out of gen0): redo the phase until no GC ran in it.
        // This redoes the setup, not the test: no assertion has run yet.
        var attempt = 0;
        do
        {
            GcSurvival.Reset();
            var gcs = GC.CollectionCount(0);
            holder = NewHolder(kept, 100);
            TrackGarbage(dropped, 50);
            if (GC.CollectionCount(0) == gcs)
            {
                break;
            }
        }
        while (++attempt < 50);

        const long keptBytes = 100 * 1000, droppedBytes = 50 * 1000;

        // A gen0 GC: what is kept leaves gen0, what is not dies there. The GC may keep so few
        // survivors in gen0: see CollectUntilOutOfGen0. The dropped arrays died in the first GC, so
        // the later ones see only what is kept.
        GC.Collect(0, GCCollectionMode.Forced, blocking: true);
        CollectUntilOutOfGen0(holder.Arrays!);
        GcSurvival.Poll();
        var (k, d) = (Of("test.kept"), Of("test.dropped"));
        Assert.Equal(keptBytes, k.Allocated);
        Assert.Equal(keptBytes, k.Promoted0);
        Assert.Equal(0, k.Died0 + k.Died1 + k.Died2);
        Assert.Equal(droppedBytes, d.Died0);
        Assert.Equal(0, d.Promoted0);
        Assert.Equal(0, d.Live0 + d.Live1 + d.Live2);

        // A full GC: the kept arrays reach gen2.
        GC.Collect(2, GCCollectionMode.Forced, blocking: true);
        GcSurvival.Poll();
        k = Of("test.kept");
        Assert.Equal(keptBytes, k.Promoted1);
        Assert.Equal(keptBytes, k.Live2);
        Assert.Equal(0, k.Live0 + k.Live1);

        // Dropped now, they die in gen2: charged to Died2, and no longer live.
        holder.Arrays = null;
        GC.Collect(2, GCCollectionMode.Forced, blocking: true);
        GcSurvival.Poll();
        k = Of("test.kept");
        Assert.Equal(keptBytes, k.Died2);
        Assert.Equal(0, k.Live0 + k.Live1 + k.Live2);
        Assert.Equal(keptBytes, k.Promoted0); // counted once, however many GCs it lived through
        GC.KeepAlive(holder);
    }

    [Fact]
    public void TheSentinel_PollsAfterEveryGc()
    {
        GcSurvival.Track(new byte[10], 34, GcSurvival.Category("test.sentinel")); // arms the sentinel
        var seen = GcSurvival.GcsSeen;

        // Other tests' GCs run concurrently: one can find the sentinel dead while it is being
        // finalized, before it re-arms, so the GC here may see none. The next GC sees the new one.
        for (var i = 0; i < 10 && GcSurvival.GcsSeen <= seen; i++)
        {
            GC.Collect(0, GCCollectionMode.Forced, blocking: true);
            GC.WaitForPendingFinalizers();
        }

        Assert.True(GcSurvival.GcsSeen > seen, "the sentinel polled after none of 10 forced GCs");
        Assert.NotEmpty(GcSurvival.History());
    }

    private static GcSurvival.Totals Of(string name) => GcSurvival.Snapshot().Single(c => c.Name == name).Totals;

    // A compacting gen0 GC promotes its survivors only if they exceed a threshold (a fraction of
    // gen0's minimum budget, so it grows with the L3 cache) or gen1 is smaller than that threshold
    // (decide_on_promotion_surv in the runtime's gc.cpp). The 100 KB kept here is under it, and while
    // parallel tests fill gen0 with garbage every GC compacts: the arrays can then stay in gen0
    // however many GCs run, or however long the test waits (#237). So each retry adds survivors,
    // doubling up to 128 MB in all, until the GC promotes everything that survives.
    private static void CollectUntilOutOfGen0(List<byte[]> arrays)
    {
        const int maxGcs = 100, maxBallastMb = 128;
        var (gen0, gen1, gen2) = (GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2));
        var ballast = new List<byte[]>();
        var ballastMb = 0;
        for (var i = 0; i < maxGcs && AnyInGen0(arrays); i++)
        {
            for (var target = Math.Min(Math.Max(1, ballastMb * 2), maxBallastMb); ballastMb < target; ballastMb++)
            {
                // Small arrays: one of 85,000 bytes or more would go to the LOH, not gen0.
                for (var k = 0; k < 1024; k++)
                {
                    ballast.Add(new byte[1024]);
                }
            }

            GC.Collect(0, GCCollectionMode.Forced, blocking: true);
        }

        GC.KeepAlive(ballast);
        if (AnyInGen0(arrays))
        {
            var info = GC.GetGCMemoryInfo(GCKind.Any);
            Assert.Fail(
                $"kept arrays stayed in gen0 through {maxGcs} forced gen0 GCs with {ballastMb} MB of ballast; "
                + $"GCs since: gen0 {GC.CollectionCount(0) - gen0}, gen1 {GC.CollectionCount(1) - gen1}, "
                + $"gen2 {GC.CollectionCount(2) - gen2}; last GC: gen{info.Generation}, compacted {info.Compacted}, "
                + $"promoted {info.PromotedBytes} bytes, pinned {info.PinnedObjectsCount}, gen1 size "
                + $"{info.GenerationInfo[1].SizeAfterBytes}; latency mode {System.Runtime.GCSettings.LatencyMode}");
        }
    }

    private static bool AnyInGen0(List<byte[]> arrays)
    {
        foreach (var a in arrays)
        {
            if (GC.GetGeneration(a) == 0)
            {
                return true;
            }
        }

        return false;
    }

    // The list is built in its own frame, never this test's: in a Debug build the JIT keeps the
    // returned reference in a frame temp it reports live until the method returns, so the arrays
    // survived `holder.Arrays = null` and Died2 read 0 on every Debug run (Release passed).
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static Holder NewHolder(int category, int n) => new() { Arrays = TrackArrays(category, n) };

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static List<byte[]> TrackArrays(int category, int n)
    {
        var list = new List<byte[]>();
        for (var i = 0; i < n; i++)
        {
            var a = new byte[1000 - 24];
            GcSurvival.Track(a, 1000, category);
            list.Add(a);
        }

        return list;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void TrackGarbage(int category, int n)
    {
        for (var i = 0; i < n; i++)
        {
            GcSurvival.Track(new byte[1000 - 24], 1000, category);
        }
    }
}
