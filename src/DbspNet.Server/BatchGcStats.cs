// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;

namespace DbspNet.Server;

/// <summary>What the .NET runtime did during one batch, from resume to drained: collections per
/// generation, total GC pause, bytes allocated, and the process's CPU time, plus the GC shape it
/// ran with. Reported in <c>/wait</c> so a harness that never sees the server's stderr (ivm-bench
/// CI) still records whether a batch's CPU went to GC or to the engine. With background GC off
/// (ivm-bench's setting) every collection is blocking, and server GC runs one thread per heap
/// through each pause, so <c>PauseS * HeapCount</c> bounds the GC's own CPU from above.</summary>
public sealed record BatchGcStats(
    int Gen0, int Gen1, int Gen2, double PauseS, double AllocatedGiB, double ProcessCpuS,
    int HeapCount, int ProcessorCount, bool ServerGc, double HeapAfterGiB)
{
    /// <summary>The counters <see cref="Since"/> subtracts from.</summary>
    internal readonly record struct Start(int Gen0, int Gen1, int Gen2, TimeSpan Pause, long Allocated, TimeSpan Cpu);

    internal static Start Now()
    {
        using var p = Process.GetCurrentProcess();
        return new Start(
            GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2),
            GC.GetTotalPauseDuration(), GC.GetTotalAllocatedBytes(false), p.TotalProcessorTime);
    }

    internal static BatchGcStats Since(Start s)
    {
        var e = Now();
        const double GiB = 1024.0 * 1024 * 1024;
        var info = GC.GetGCMemoryInfo(GCKind.Any);
        return new BatchGcStats(
            // CollectionCount(n) counts every collection of generation n or higher; report each
            // generation's own collections.
            Gen0: (e.Gen0 - s.Gen0) - (e.Gen1 - s.Gen1),
            Gen1: (e.Gen1 - s.Gen1) - (e.Gen2 - s.Gen2),
            Gen2: e.Gen2 - s.Gen2,
            PauseS: Math.Round((e.Pause - s.Pause).TotalSeconds, 3),
            AllocatedGiB: Math.Round((e.Allocated - s.Allocated) / GiB, 2),
            ProcessCpuS: Math.Round((e.Cpu - s.Cpu).TotalSeconds, 2),
            HeapCount: HeapCountSetting(),
            ProcessorCount: Environment.ProcessorCount,
            ServerGc: System.Runtime.GCSettings.IsServerGC,
            HeapAfterGiB: Math.Round(info.HeapSizeBytes / GiB, 2));
    }

    /// <summary>The heap count the GC chose (server GC: one per CPU it sees, unless capped).</summary>
    private static int HeapCountSetting() =>
        GC.GetConfigurationVariables().TryGetValue("HeapCount", out var v) && v is IConvertible c
            ? c.ToInt32(System.Globalization.CultureInfo.InvariantCulture)
            : 1;

    /// <summary>One line for the server's log.</summary>
    public override string ToString() =>
        $"gen0={Gen0} gen1={Gen1} gen2={Gen2} pause={PauseS:F2}s alloc={AllocatedGiB:F2}GiB cpu={ProcessCpuS:F1}s " +
        $"heaps={HeapCount} cpus={ProcessorCount} server={ServerGc} heap_after={HeapAfterGiB:F2}GiB";
}
