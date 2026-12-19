// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

/// <summary>
/// An operator's (or a trace's) cheap resident-bytes estimate (docs/design-memory-limits.md, D4): the
/// bytes of its blocks that are in memory, plus its managed entries times a per-trace average, with the
/// bytes its spilled blocks would take once loaded (uncompressed, not their size on disk) apart. Read from counts the state already keeps:
/// O(runs and blocks), never O(rows), allocating nothing, so a memory-budget report can read it after an
/// out-of-memory. Never the heap walker (<see cref="RootCircuit.CollectStateFootprint"/>).
/// </summary>
/// <param name="BlockBytes">Bytes of the state's blocks that are in memory.</param>
/// <param name="ManagedEntries">Entries (rows, or groups for a managed indexed trace) held as managed
/// objects, not blocks.</param>
/// <param name="ManagedBytes">The managed entries' estimated bytes: <paramref name="ManagedEntries"/> times
/// the trace's average (its own blocks' encoded bytes per entry, or <see cref="DefaultEntryBytes"/>
/// when it has none; a few stores keep their own estimate).</param>
/// <param name="SpilledBytes">Bytes the state's blocks not in memory would take once loaded: uncompressed,
/// not their size on disk.</param>
/// <param name="BlockEntries">Entries held in blocks, resident or spilled.</param>
internal readonly record struct MemoryEstimate(
    long BlockBytes, long ManagedEntries, long ManagedBytes, long SpilledBytes, long BlockEntries)
{
    /// <summary>
    /// Bytes per managed entry for a trace with no blocks of its own to average: a ranking default, not
    /// a measurement. The real figure varies by row width and representation; the estimate only has to
    /// order operators.
    /// </summary>
    internal const int DefaultEntryBytes = 128;

    /// <summary>The estimate of resident bytes: blocks in memory plus the managed entries' bytes.</summary>
    public long ResidentBytes => BlockBytes + ManagedBytes;

    /// <summary>Every byte held, in memory or spilled: <see cref="ResidentBytes"/> plus <see cref="SpilledBytes"/>.
    /// What reading the whole state back (a full view write) costs, wherever its blocks are now.</summary>
    public long TotalBytes => ResidentBytes + SpilledBytes;

    /// <summary>Entries held, in memory or spilled: managed, and in blocks or spilled batches.</summary>
    public long Entries => ManagedEntries + BlockEntries;

    /// <summary><paramref name="entries"/> managed entries at <paramref name="bytesPerEntry"/> each.</summary>
    public static MemoryEstimate Managed(long entries, long bytesPerEntry = DefaultEntryBytes) =>
        new(0, entries, entries * bytesPerEntry, 0, 0);

    /// <summary>Managed state whose bytes the store estimates itself.</summary>
    public static MemoryEstimate ManagedBytesOf(long entries, long bytes) => new(0, entries, bytes, 0, 0);

    public static MemoryEstimate operator +(MemoryEstimate a, MemoryEstimate b) => new(
        a.BlockBytes + b.BlockBytes,
        a.ManagedEntries + b.ManagedEntries,
        a.ManagedBytes + b.ManagedBytes,
        a.SpilledBytes + b.SpilledBytes,
        a.BlockEntries + b.BlockEntries);

    public static MemoryEstimate Add(MemoryEstimate a, MemoryEstimate b) => a + b;

    /// <summary>
    /// The bytes and entries of <paramref name="block"/>: in memory or spilled, as it is now. Reads the
    /// block's own counts, never its body.
    /// </summary>
    internal static MemoryEstimate Of(DbspNet.Core.Operators.Stateful.Blocks.ITraceBlock block) =>
        new(block.ResidentBytes, 0, 0, block.SpilledBytes, block.Count);
}
