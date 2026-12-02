// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Operators.Stateful.Blocks;

/// <summary>
/// Which traces the compiler holds as reference-free blocks (docs/design-flat-trace-state.md §3): joins
/// (structural inner and outer), aggregates' input traces, DISTINCT's trace, stored output views (and
/// with them an incremental output connector's row index, §3.9–§3.10), and the window aggregate's large
/// partitions as ordered chunks (§3.15–§3.18); flat trace family and block-encodable columns only.
/// <b>On by default</b> (since 2026-11-02: ivm-bench and Nexmark neutral or better, the retained heap
/// about −90%, docs/design-flat-trace-state.md §3.25); <c>DBSPNET_TRACE_BLOCKS=off</c> turns every kind
/// off. A blocked trace freezes every insert into blocks in its own step (<see cref="DefaultFreezeEntries"/>),
/// as Feldera's inserts all go to storage: the delta's objects then die young instead of surviving into
/// gen1/gen2 while 65,536 entries pile up (the default before 2026-11-28). TPC-DI batch 1 in ivm-bench's
/// Linux container −4.3% (docs/design-tpcdi-batch1.md §7c). Blocks hold 1,024 entries.
/// <see cref="Use"/> overrides these in an async context (tests). Read at compile time.
/// </summary>
internal static class TraceBlocksMode
{
    private static readonly bool Default = Configuration.DbspNetSettings.Current.TraceBlocks;

    private static readonly bool DefaultAggregate = Default;

    private static readonly bool DefaultView = Default;

    private static readonly bool DefaultDistinct = Default;

    // On since §3.18: small partitions managed, large ones as ordered chunks.
    private static readonly bool DefaultWindow = Default;

    private const int DefaultFreeze = DefaultFreezeEntries;

    /// <summary>The freeze threshold: every insert.</summary>
    internal const int DefaultFreezeEntries = 1;

    private const int DefaultBlock = 1024;

    private static readonly AsyncLocal<(bool Join, int Freeze, int Block, bool Aggregate, bool View, bool Distinct, bool Window)?> Override = new();

    /// <summary>Whether join traces are compiled as blocks.</summary>
    public static bool Join => Override.Value?.Join ?? Default;

    /// <summary>Whether aggregate input traces are compiled as blocks.</summary>
    public static bool Aggregate => Override.Value?.Aggregate ?? DefaultAggregate;

    /// <summary>Whether stored output views are compiled as blocks.</summary>
    public static bool View => Override.Value?.View ?? DefaultView;

    /// <summary>Whether DISTINCT's traces are compiled as blocks.</summary>
    public static bool Distinct => Override.Value?.Distinct ?? DefaultDistinct;

    /// <summary>Whether the window aggregate's per-partition input is compiled as blocks (§3.13).</summary>
    public static bool Window => Override.Value?.Window ?? DefaultWindow;

    /// <summary>Rows at which a blocked window partition moves to ordered chunks (§3.15), default 512.</summary>
    public static int PromoteRows => PromoteOverride.Value ?? DefaultPromote;

    /// <summary>Rows per ordered chunk (§3.15), default 512.</summary>
    public static int ChunkRows => ChunkOverride.Value ?? DefaultChunk;

    private const int DefaultPromote = 512;

    private const int DefaultChunk = 512;

    private static readonly AsyncLocal<int?> PromoteOverride = new();

    private static readonly AsyncLocal<int?> ChunkOverride = new();

    /// <summary><see cref="PromoteRows"/> and <see cref="ChunkRows"/> in the current async context
    /// until the result is disposed (tests).</summary>
    public static IDisposable UseChunks(int promoteRows, int chunkRows)
    {
        var (p, c) = (PromoteOverride.Value, ChunkOverride.Value);
        PromoteOverride.Value = promoteRows;
        ChunkOverride.Value = chunkRows;
        return new Restore(() => (PromoteOverride.Value, ChunkOverride.Value) = (p, c));
    }

    /// <summary>Managed entries that make a blocked trace freeze.</summary>
    public static int FreezeEntries => Override.Value?.Freeze ?? DefaultFreeze;

    /// <summary>Entries per block.</summary>
    public static int BlockEntries => Override.Value?.Block ?? DefaultBlock;

    /// <summary>These settings in the current async context until the result is disposed;
    /// <paramref name="aggregate"/>, <paramref name="view"/> and <paramref name="distinct"/> default to
    /// <paramref name="join"/> (as <c>all</c>), and <paramref name="window"/> too.</summary>
    public static IDisposable Use(
        bool join, int? freezeEntries = null, int? blockEntries = null, bool? aggregate = null, bool? view = null, bool? distinct = null,
        bool? window = null)
    {
        var previous = Override.Value;
        Override.Value = (join, freezeEntries ?? FreezeEntries, blockEntries ?? BlockEntries, aggregate ?? join, view ?? join, distinct ?? join, window ?? join);
        return new Restore(() => Override.Value = previous);
    }

    private sealed class Restore(Action undo) : IDisposable
    {
        public void Dispose() => undo();
    }
}
