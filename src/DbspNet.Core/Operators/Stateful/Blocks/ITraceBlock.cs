// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Collections;

namespace DbspNet.Core.Operators.Stateful.Blocks;

/// <summary>
/// One immutable, reference-free block of an indexed trace (docs/design-flat-trace-state.md §2.2):
/// entries in ascending unsigned key-hash order (a giant group's hash can continue into the next
/// block of its run). Core reads it
/// through this interface; the encoding (the v3 run block) lives in DbspNet.Persistence, which
/// knows Arrow and the SQL cell types.
/// </summary>
internal interface ITraceBlock
{
    /// <summary>The block with its bytes in memory, to read many times: itself, or a file-backed
    /// block's loaded body (docs/design-bounded-memory.md §3.1) — which a cache may otherwise drop
    /// between two reads.</summary>
    ITraceBlock Body => this;

    /// <summary>The block's bytes for one read that must leave the block as it found it (a metric
    /// counting the trace): a resident body as <see cref="Body"/>, without marking it referenced; a
    /// file block's unread bytes read for this caller only, neither kept nor admitted to the block
    /// cache. Otherwise a profiler reading the metric would fault every spilled block back in.</summary>
    ITraceBlock ScanBody => this;

    /// <summary>Whether the block's bytes are in memory (a file block may not have read them yet).</summary>
    bool Resident => true;

    /// <summary>The block's bytes in memory now (docs/design-memory-limits.md, D4): its body's, or for
    /// a file block whose body is not loaded those of the value hashes it keeps, if any. A count, never a read.</summary>
    long ResidentBytes => 0;

    /// <summary>The bytes a load of the block would allocate, while it is not in memory: a file block's
    /// uncompressed message length while its body is not loaded, else 0. Not its size on disk, which a codec
    /// makes smaller: memory estimates and the D2 output decision add it to <see cref="ResidentBytes"/>
    /// (docs/design-memory-limits.md).</summary>
    long SpilledBytes => 0;

    /// <summary>Entries in the block.</summary>
    int Count { get; }

    /// <summary>The smallest key hash (unsigned).</summary>
    uint FirstHash { get; }

    /// <summary>The largest key hash (unsigned).</summary>
    uint LastHash { get; }

    /// <summary>Each entry's key hash, ascending as unsigned.</summary>
    ReadOnlySpan<uint> Hashes { get; }

    /// <summary>Entry <paramref name="i"/>'s weight.</summary>
    long Weight(int i);

    /// <summary>The first entry whose key hash is not below <paramref name="hash"/>.</summary>
    int LowerBound(uint hash);

    /// <summary>Whether entry <paramref name="i"/>'s key equals <paramref name="key"/> cell by cell
    /// (<c>object.Equals</c>), without decoding it.</summary>
    bool KeyEquals(int i, StructuralRow key);

    /// <summary>Entry <paramref name="i"/>'s value row hash (<see cref="StructuralRow.GetHashCode"/>
    /// of its decoded value), without decoding it on the step path: written at freeze, computed
    /// once for a block restored from a file. In a format with a <see cref="ITraceBlockFormat.ValueOrder"/>, that of
    /// the value instead.</summary>
    int ValueHash(int i);

    /// <summary>Every entry's <see cref="ValueHash"/>, to search them for one.</summary>
    ReadOnlySpan<int> ValueHashes { get; }

    /// <summary>Whether entry <paramref name="i"/>'s value equals <paramref name="value"/> cell by
    /// cell (<c>object.Equals</c>), without decoding it. Row equality also needs equal hashes —
    /// compare <see cref="ValueHash"/> first.</summary>
    bool ValueEquals(int i, StructuralRow value);

    /// <summary>Entry <paramref name="i"/>'s key, decoded (strings copied).</summary>
    StructuralRow Key(int i);

    /// <summary>Entry <paramref name="i"/>'s key, decoded with its strings aliasing the block's bytes
    /// (immutable, so safe; the row keeps the block's bytes alive while it lives).</summary>
    StructuralRow KeyAliased(int i);

    /// <summary>Every entry's key, as <see cref="KeyAliased"/>, decoded a column at a time so each
    /// column's cells are allocated together — what a column-wise reader (an Arrow write) reads fastest.</summary>
    StructuralRow[] KeysAliased();

    /// <summary>Entry <paramref name="i"/>'s value, decoded (strings copied).</summary>
    StructuralRow Value(int i);

    /// <summary>Entry <paramref name="i"/>'s value cell <paramref name="column"/>, boxed (strings
    /// copied) — one cell, for a predicate that reads a few.</summary>
    object? ValueCell(int i, int column);

    /// <summary>Box entry <paramref name="i"/>'s value cells into <paramref name="destination"/>
    /// from <paramref name="at"/> (strings copied).</summary>
    void ValueCellsInto(int i, object?[] destination, int at);
}

/// <summary>Encodes a trace's entries as <see cref="ITraceBlock"/>s: one per trace, carrying its
/// key and value schema.</summary>
internal interface ITraceBlockFormat
{
    /// <summary>Names the layout: two formats with one id encode and read the same blocks, whichever process made
    /// them. An exchange matches its spilled buckets by it (docs/design-distributed.md, D4).</summary>
    string Id { get; }

    /// <summary>Whether <paramref name="other"/> is this format, by <see cref="Id"/>.</summary>
    bool SameAs(ITraceBlockFormat other) => ReferenceEquals(this, other) || string.Equals(Id, other.Id, StringComparison.Ordinal);

    /// <summary>Columns in a value row.</summary>
    int ValueColumns { get; }

    /// <summary>What a block holds as a value's <see cref="ITraceBlock.ValueHash"/> in place of the row's own hash: a number
    /// whose unsigned order a key's entries keep in every run (<see cref="BlockedIndexedTrace.ProbeWithin"/>). Equal rows
    /// have equal numbers, and it never raises. Null for the row's own hash.</summary>
    Func<IReadOnlyList<object?>, int>? ValueOrder => null;

    /// <summary>Writes a trace of this format as a run chain only a block cache reads back
    /// (docs/design-bounded-memory.md §3.7); null if the format cannot.</summary>
    IBlockedTraceCodec? BackingCodec => null;

    /// <summary>Whether a block of <paramref name="other"/> reads as one of this format's: the same cell
    /// layout, so a trace of this format can adopt another's runs without decoding them
    /// (docs/design-bounded-memory.md §5.19). Column names may differ; a column this format holds
    /// non-nullable must be non-nullable there too.</summary>
    bool Adopts(ITraceBlockFormat other) => ReferenceEquals(this, other);

    /// <summary>About how many bytes one entry adds to a block (fixed widths plus string bytes), so
    /// blocks can be cut below the large-object-heap threshold.</summary>
    int EntryBytes(StructuralRow key, StructuralRow value);

    /// <summary>Encode entries <c>[0, count)</c> — ascending unsigned <paramref name="hashes"/>,
    /// each the hash of its key — as one block.</summary>
    ITraceBlock Encode(StructuralRow[] keys, StructuralRow[] values, long[] weights, int[] hashes, int count);

    /// <summary>As <see cref="Encode"/>, given each value's <see cref="ValueOrder"/>, which costs an expression to compute.</summary>
    ITraceBlock EncodeOrdered(StructuralRow[] keys, StructuralRow[] values, long[] weights, int[] hashes, int[] valueOrders, int count) =>
        Encode(keys, values, weights, hashes, count);

    /// <summary>A block whose entry i has the key of <paramref name="sources"/>[i] at
    /// <paramref name="indexes"/>[i] (blocks whose keys this format's are) and the one BIGINT value
    /// <paramref name="values"/>[i], copied without decoding; null when the format cannot
    /// (docs/design-bounded-memory.md §3h).</summary>
    ITraceBlock? Gather(ITraceBlock[] sources, int[] indexes, long[] values, long[] weights, int[] hashes, int count) => null;

    /// <summary>The bytes <see cref="EntryBytes"/> counts for a gathered entry: the key of
    /// <paramref name="source"/>'s entry <paramref name="index"/> and one BIGINT value. 0 when the
    /// format cannot tell (blocks are then cut by entries alone).</summary>
    int GatheredEntryBytes(ITraceBlock source, int index) => 0;

    /// <summary>A block whose entry i is <paramref name="sources"/>[i]'s entry <paramref name="indexes"/>[i]
    /// (blocks of this format), key and value copied without decoding, with weight
    /// <paramref name="weights"/>[i] and key hash <paramref name="hashes"/>[i]; its value hashes are the
    /// sources' (docs/design-bounded-memory.md §5.35: a giant group's merge). Null when the format cannot.</summary>
    ITraceBlock? Copy(ITraceBlock[] sources, int[] indexes, long[] weights, int[] hashes, int count) => null;

    /// <summary>The bytes <see cref="EntryBytes"/> counts for <paramref name="source"/>'s entry
    /// <paramref name="index"/>, read from the block. 0 when the format cannot tell.</summary>
    int CopiedEntryBytes(ITraceBlock source, int index) => 0;
}

/// <summary>Checkpoints a <see cref="BlockedIndexedTrace"/> as run files written from its blocks and
/// restores it by adopting them (docs/design-flat-trace-state.md §2.6–§2.7). Implemented in
/// DbspNet.Persistence by the trace's ordinary snapshot codec.</summary>
internal interface IBlockedTraceCodec
{
    ValueTask SaveBlockedAsync(Circuit.ISnapshotWriter writer, string fileName, BlockedIndexedTrace trace, CancellationToken cancellationToken);

    ValueTask LoadBlockedAsync(Circuit.ISnapshotReader reader, string fileName, BlockedIndexedTrace trace, CancellationToken cancellationToken);

    /// <summary>Write <paramref name="trace"/> as run files a block cache can evict to, and nothing
    /// else: a no-op unless the snapshot layout is runs. Restore never reads it.</summary>
    ValueTask SaveBackingAsync(Circuit.ISnapshotWriter writer, string fileName, BlockedIndexedTrace trace, CancellationToken cancellationToken) =>
        ValueTask.CompletedTask;

    /// <summary>Write <paramref name="blocks"/> (in any hash order) to one backing file; once the
    /// checkpoint commits, <paramref name="onCommit"/> receives their file-backed twins, in order. A
    /// no-op unless the snapshot layout is runs.</summary>
    ValueTask SaveBackingBlocksAsync(
        Circuit.ISnapshotWriter writer, string fileName, IReadOnlyList<ITraceBlock> blocks, Action<ITraceBlock[]> onCommit, CancellationToken cancellationToken) =>
        ValueTask.CompletedTask;

    /// <summary>Whether <paramref name="writer"/> can take a block set (a runs-layout checkpoint,
    /// docs/design-bounded-memory.md §3g).</summary>
    bool SupportsBlockSets(Circuit.ISnapshotWriter writer) => false;

    /// <summary>Write <paramref name="blocks"/> (in no hash order) and <paramref name="meta"/> as
    /// checkpoint state: blocks already written by an earlier checkpoint are named again, the rest
    /// copied raw; a set unchanged since <paramref name="owner"/>'s last commit writes nothing. On commit
    /// <paramref name="onCommit"/> receives each block's durable twin, in order.</summary>
    ValueTask SaveBlockSetAsync(
        Circuit.ISnapshotWriter writer, string fileName, object owner, IReadOnlyList<ITraceBlock> blocks, ReadOnlyMemory<byte> meta,
        Action<ITraceBlock[]> onCommit, CancellationToken cancellationToken) =>
        throw new NotSupportedException("this codec writes no block sets");

    /// <summary>A block set's metadata and lazily read blocks; null when the snapshot has none.
    /// Unchanged, <paramref name="owner"/>'s next save names it again.</summary>
    ValueTask<(byte[] Meta, ITraceBlock[] Blocks)?> LoadBlockSetAsync(
        Circuit.ISnapshotReader reader, string fileName, object owner, CancellationToken cancellationToken) =>
        ValueTask.FromResult<(byte[], ITraceBlock[])?>(null);
}
