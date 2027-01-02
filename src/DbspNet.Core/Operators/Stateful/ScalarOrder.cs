// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Collections;

namespace DbspNet.Core.Operators.Stateful;

/// <summary>
/// Keeps the outer rows of a <see cref="FilteredScalarJoinOp"/> in the order of the value its filter compares with the
/// scalar (docs/design-scalar-comparison-join.md §10), so that a scalar that moves reads only the rows between the old
/// and the new threshold. The trace is keyed by a <b>bucket</b> of that value, whose order is also the trace's hash
/// (<see cref="Hash"/>): merging, spilling and checkpoints are those of any trace.
/// <para>A correlated scalar's rows keep their key, and the bucket orders the entries <see cref="WithinKey"/>: the trace's blocks
/// hold it (<see cref="ValueHash"/>) where others hold the value's hash.</para>
/// </summary>
/// <param name="bucketOf">The bucket of an outer row. Never raises: a row whose value does is <see cref="Unordered"/>.</param>
/// <param name="moved">For the old and the new scalar, the bucket ranges (inclusive, ascending, disjoint) that hold every row
/// whose answer may differ; null for all rows. The filter decides for each row read, so a range may be too wide.</param>
internal sealed class ScalarOrder(Func<IReadOnlyList<object?>, int> bucketOf, Func<object?, object?, IReadOnlyList<(int First, int Last)>?> moved)
{
    /// <summary>The bucket of rows with no value to order by, since computing it raises. Read at every move.</summary>
    public const int Unordered = int.MinValue;

    /// <summary>The bucket of rows whose value is NULL: they pass no comparison, so only a move that reads all rows
    /// reads them.</summary>
    public const int Null = int.MinValue + 1;

    /// <summary>The lowest bucket a value may have.</summary>
    public const int FirstValue = int.MinValue + 2;

    /// <summary>The highest bucket a value may have.</summary>
    public const int LastValue = int.MaxValue;

    /// <summary>Whether the trace is keyed as the join is, and the buckets order each key's entries; else it is keyed by
    /// bucket, for a join with one key.</summary>
    public bool WithinKey { get; init; }

    public Func<IReadOnlyList<object?>, int> BucketOf { get; } = bucketOf;

    /// <summary>What a trace ordered <see cref="WithinKey"/> has for a value's hash: it compares (unsigned) as the buckets do.</summary>
    public int ValueHash(IReadOnlyList<object?> row) => HashOf(BucketOf(row));

    public Func<object?, object?, IReadOnlyList<(int First, int Last)>?> Moved { get; } = moved;

    /// <summary>The trace's key for a bucket.</summary>
    public static StructuralRow Key(int bucket) => new([bucket]);

    /// <summary>The trace's hash, which compares (unsigned) as the buckets do. Any row but a key has its own hash: a run file
    /// records that of a fixed row, to notice a changed hash function.</summary>
    public static int Hash(StructuralRow key) => key.Count == 1 && key[0] is int bucket ? HashOf(bucket) : key.GetHashCode();

    public static int HashOf(int bucket) => bucket ^ int.MinValue;

    /// <summary>The key with a hash: no two keys share one.</summary>
    public static StructuralRow KeyOf(uint hash) => Key((int)hash ^ int.MinValue);
}
