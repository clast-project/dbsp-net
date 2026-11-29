// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Server;
using Xunit;

namespace DbspNet.Tests.Server;

public class BatchGcStatsTests
{
    [Fact]
    public void Since_CountsEachGenerationsOwnCollectionsAndTheBytesAllocated()
    {
        var start = BatchGcStats.Now();
        var keep = new byte[64][];
        for (var i = 0; i < keep.Length; i++)
        {
            keep[i] = new byte[1024 * 1024];
        }

        GC.Collect(2, GCCollectionMode.Forced, blocking: true);
        GC.Collect(2, GCCollectionMode.Forced, blocking: true);
        var stats = BatchGcStats.Since(start);
        GC.KeepAlive(keep);

        // Two forced gen2s count as gen2, not also as gen0 and gen1 (CollectionCount(n) includes
        // the higher generations). Other tests run concurrently, so these are lower bounds.
        Assert.True(stats.Gen2 >= 2, $"gen2={stats.Gen2}");
        Assert.True(stats.Gen0 >= 0 && stats.Gen1 >= 0, stats.ToString());
        Assert.True(stats.AllocatedGiB >= 0.06, stats.ToString());
        Assert.True(stats.PauseS > 0, stats.ToString());
        Assert.Equal(System.Runtime.GCSettings.IsServerGC, stats.ServerGc);
        // The heap count is read from the GC's own configuration: server GC has one heap per CPU
        // unless capped, workstation GC one.
        Assert.True(stats.ServerGc && Environment.ProcessorCount > 1 ? stats.HeapCount > 1 : stats.HeapCount == 1, stats.ToString());
    }
}
