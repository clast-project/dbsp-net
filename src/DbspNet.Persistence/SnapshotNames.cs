// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using DbspNet.Core.IO;

namespace DbspNet.Persistence;

/// <summary>
/// The snapshot directory names this process has used in each store, so that none is used twice. A run file
/// is named after the directory of the checkpoint that wrote it, and live state remembers those names. Once
/// a directory is pruned its name looks free, and another circuit at that tick would write other rows under
/// names the first circuit still takes for its own (issue #221).
/// </summary>
/// <remarks>Three numbers a store, not a list: a tick past the last one is new, and an earlier tick takes a
/// generation past every one used. A program whose ticks only grow gets the names it always got.</remarks>
internal static class SnapshotNames
{
    private sealed class Used
    {
        public long LastTick = -1;
        public int LastTickGeneration;
        public int MaxGeneration;
    }

    // By the store's identity, as CheckpointCleanup: a local store's root, else the instance.
    private static readonly ConcurrentDictionary<string, Used> Local = new(StringComparer.Ordinal);
    private static readonly ConditionalWeakTable<ITableFileSystem, Used> Others = new();

    /// <summary>The generation to use at <paramref name="tick"/>: <paramref name="free"/>, the first one no
    /// directory in the store has, or a later one if this process may have used that.</summary>
    internal static int Take(ITableFileSystem fs, long tick, int free)
    {
        var used = fs is IO.Local.LocalTableFileSystem local
            ? Local.GetOrAdd(local.RootPath, static _ => new Used())
            : Others.GetValue(fs, static _ => new Used());
        lock (used)
        {
            var generation = tick > used.LastTick ? free
                : tick == used.LastTick ? Math.Max(free, used.LastTickGeneration + 1)
                : Math.Max(free, used.MaxGeneration + 1);
            if (tick >= used.LastTick)
            {
                (used.LastTick, used.LastTickGeneration) = (tick, generation);
            }

            used.MaxGeneration = Math.Max(used.MaxGeneration, generation);
            return generation;
        }
    }
}
