// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Aggregators;

namespace DbspNet.Core.Operators.Stateful;

/// <summary>
/// Extension methods on <see cref="CircuitBuilder"/> for stateful Z-set
/// operators: distinct, incremental join, incremental aggregate.
/// </summary>
public static class StatefulOperators
{
    /// <summary>
    /// Input-side lateness enforcement: drops rows whose <paramref name="monotone"/>
    /// value is strictly below the current frontier, and advances
    /// <paramref name="frontier"/> to <c>maxSeen − lateness</c>. Returns the
    /// filtered stream. Wire the same <paramref name="frontier"/> into
    /// downstream stateful operators (e.g. <see cref="IncrementalAggregate"/>)
    /// so they GC unreachable state.
    /// </summary>
    public static Stream<ZSet<TRow, Z64>> EnforceLateness<TRow>(
        this CircuitBuilder builder,
        Stream<ZSet<TRow, Z64>> input,
        Func<TRow, long> monotone,
        long lateness,
        MutableFrontier frontier)
        where TRow : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(monotone);
        ArgumentNullException.ThrowIfNull(frontier);

        var output = new Stream<ZSet<TRow, Z64>>(ZSet<TRow, Z64>.Empty);
        var op = new LatenessOperator<TRow>(input, output, monotone, lateness, frontier);
        builder.AddRawOperator(op);

        // On a parallel build, agree maxSeen across the replicas at every step boundary, so each one
        // drops late rows against the global frontier, not its own shard's.
        builder.JoinGlobalMax(op);
        return output;
    }

    /// <summary>
    /// <see cref="EnforceLateness{TRow}"/> that also returns a reader of how many rows it has dropped
    /// so far (on a parallel build, all workers together, as of the last completed tick) and, when
    /// <paramref name="withRows"/>, the rows it drops each tick, with their weights (<c>error_view</c>'s
    /// late rows); without, it keeps no copy of them and the stream is null.
    /// </summary>
    internal static (Stream<ZSet<TRow, Z64>> Output, Stream<ZSet<TRow, Z64>>? Late, Func<long> Dropped) EnforceLatenessWithLate<TRow>(
        this CircuitBuilder builder,
        Stream<ZSet<TRow, Z64>> input,
        Func<TRow, long> monotone,
        long lateness,
        MutableFrontier frontier,
        bool withRows = true)
        where TRow : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        var output = new Stream<ZSet<TRow, Z64>>(ZSet<TRow, Z64>.Empty);
        var late = withRows ? new Stream<ZSet<TRow, Z64>>(ZSet<TRow, Z64>.Empty) : null;
        var op = new LatenessOperator<TRow>(input, output, monotone, lateness, frontier, late);
        builder.AddRawOperator(op);
        builder.JoinGlobalMax(op);
        return (output, late, builder.JoinGlobalSum(() => op.DroppedCount));
    }

    /// <summary>
    /// Temporal filter (the advancing-clock predicate): keep each input row
    /// only while the logical clock <paramref name="clock"/> lies inside the
    /// row's validity window — <c>now {&gt;|&gt;=} timeKey + appearOffset</c> and
    /// <c>now {&lt;|&lt;=} timeKey + disappearOffset</c> — emitting inserts and
    /// retractions as the clock advances with no new input. A null offset leaves
    /// that side unbounded; a null <paramref name="timeKey"/> value is never
    /// valid. Offsets are in the same unit as the clock (microseconds).
    /// </summary>
    public static Stream<ZSet<TRow, Z64>> TemporalFilter<TRow>(
        this CircuitBuilder builder,
        Stream<ZSet<TRow, Z64>> input,
        Func<TRow, long?> timeKey,
        long? appearOffsetMicros,
        bool appearInclusive,
        long? disappearOffsetMicros,
        bool disappearInclusive,
        IFrontier clock,
        IZSetTraceCodec<TRow, Z64>? snapshotCodec = null)
        where TRow : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(timeKey);
        ArgumentNullException.ThrowIfNull(clock);

        var output = new Stream<ZSet<TRow, Z64>>(ZSet<TRow, Z64>.Empty);
        builder.AddRawOperator(new TemporalFilterOp<TRow>(
            input, output, timeKey, appearOffsetMicros, appearInclusive,
            disappearOffsetMicros, disappearInclusive, clock, snapshotCodec));
        return output;
    }

    public static Stream<ZSet<TKey, TWeight>> Distinct<TKey, TWeight>(
        this CircuitBuilder builder,
        Stream<ZSet<TKey, TWeight>> input,
        IZSetTraceCodec<TKey, TWeight>? snapshotCodec = null,
        IFrontier? frontier = null,
        Func<TKey, long>? monotoneKey = null)
        where TKey : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);

        var output = new Stream<ZSet<TKey, TWeight>>(ZSet<TKey, TWeight>.Empty);
        builder.AddRawOperator(new DistinctOp<TKey, TWeight>(input, output, snapshotCodec, frontier, monotoneKey));
        return output;
    }

    /// <summary>DISTINCT over structural rows with its trace held as blocks
    /// (<see cref="Blocks.BlockedZSetTrace"/>, docs/design-flat-trace-state.md §3.7).</summary>
    internal static Stream<ZSet<StructuralRow, Z64>> BlockedDistinct(
        this CircuitBuilder builder,
        Stream<ZSet<StructuralRow, Z64>> input,
        Blocks.ITraceBlockFormat format,
        IZSetTraceCodec<StructuralRow, Z64>? snapshotCodec,
        IFrontier? frontier,
        Func<StructuralRow, long>? monotoneKey)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var output = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty);
        builder.AddRawOperator(new DistinctOp<StructuralRow, Z64>(
            input, output, snapshotCodec, frontier, monotoneKey, new Blocks.BlockedZSetTrace(format)));
        return output;
    }

    /// <summary>
    /// Incremental TOP-K (<c>ORDER BY … LIMIT [OFFSET]</c>): keep the rows
    /// occupying sort positions <c>[offset, offset + limit)</c> under
    /// <paramref name="comparer"/>'s total order, maintained as rows enter and
    /// leave the window under retraction. A null <paramref name="limit"/> means
    /// "to the end" (an <c>OFFSET</c> with no <c>LIMIT</c>).
    /// </summary>
    public static Stream<ZSet<TRow, Z64>> TopK<TRow>(
        this CircuitBuilder builder,
        Stream<ZSet<TRow, Z64>> input,
        IComparer<TRow> comparer,
        long offset,
        long? limit,
        IZSetTraceCodec<TRow, Z64>? snapshotCodec = null)
        where TRow : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(comparer);

        var output = new Stream<ZSet<TRow, Z64>>(ZSet<TRow, Z64>.Empty);
        builder.AddRawOperator(new TopKOp<TRow>(input, output, comparer, offset, limit, snapshotCodec));
        return output;
    }

    /// <summary>
    /// Incremental partitioned TOP-K — <c>ROW_NUMBER</c> / <c>RANK</c> /
    /// <c>DENSE_RANK</c> in the filter pattern
    /// <c>… OVER (PARTITION BY p ORDER BY o) &lt;= limit</c>. Keeps, per
    /// <paramref name="partitionOf"/> partition, the rows whose rank under
    /// <paramref name="order"/> is <c>&lt;= limit</c>, maintained under
    /// retraction. <paramref name="sortKeyOnly"/> orders by the <c>ORDER BY</c>
    /// keys alone so <paramref name="function"/> <c>Rank</c> / <c>DenseRank</c>
    /// can keep whole tie groups (ignored for <c>RowNumber</c>).
    /// </summary>
    public static Stream<ZSet<TRow, Z64>> PartitionedTopK<TRow, TKey>(
        this CircuitBuilder builder,
        Stream<ZSet<TRow, Z64>> input,
        Func<TRow, TKey> partitionOf,
        IComparer<TRow> order,
        IComparer<TRow> sortKeyOnly,
        RankFunction function,
        long limit,
        IEqualityComparer<TKey>? partitionComparer = null,
        IZSetTraceCodec<TRow, Z64>? snapshotCodec = null,
        Func<TRow, object?>? orderKey = null,
        bool orderDescending = false,
        bool orderNullsFirst = false)
        where TRow : notnull
        where TKey : notnull =>
        PartitionedTopK(builder, input, partitionOf, order, sortKeyOnly, function, limit, partitionComparer, snapshotCodec,
            orderKey, orderDescending, orderNullsFirst, chunkFormat: null, blockFormat: null);

    /// <summary>As the public overload, with the compact operator's state held as blocks when
    /// <paramref name="chunkFormat"/> (no key, the row) and <paramref name="blockFormat"/> (partition
    /// key, the row) are set (docs/design-bounded-memory.md §5.12).</summary>
    internal static Stream<ZSet<TRow, Z64>> PartitionedTopK<TRow, TKey>(
        this CircuitBuilder builder,
        Stream<ZSet<TRow, Z64>> input,
        Func<TRow, TKey> partitionOf,
        IComparer<TRow> order,
        IComparer<TRow> sortKeyOnly,
        RankFunction function,
        long limit,
        IEqualityComparer<TKey>? partitionComparer,
        IZSetTraceCodec<TRow, Z64>? snapshotCodec,
        Func<TRow, object?>? orderKey,
        bool orderDescending,
        bool orderNullsFirst,
        Blocks.ITraceBlockFormat? chunkFormat,
        Blocks.ITraceBlockFormat? blockFormat,
        bool holdBlocks = true)
        where TRow : notnull
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(partitionOf);
        ArgumentNullException.ThrowIfNull(order);
        ArgumentNullException.ThrowIfNull(sortKeyOnly);

        var output = new Stream<ZSet<TRow, Z64>>(ZSet<TRow, Z64>.Empty);

        // State-representation arc, variant A (docs/design-state-representation.md §4):
        // the compact operator subsumes both legacy representations below (it keeps no
        // window dictionary, so the §22 narrow key's kill-hash has nothing left to save).
        if (PartitionedTopKStateMode.Current != PartitionedTopKState.Legacy)
        {
            // Snapshots written by the legacy arm restore here: alias the fingerprint
            // to the operator that arm would have built for this plan.
            var legacy = orderKey is not null && PartitionedTopKNarrowingMode.ShouldNarrow(limit)
                ? typeof(PartitionedTopKNarrowOp<TRow, StructuralRow>)
                : typeof(PartitionedTopKOp<TRow, StructuralRow>);
            builder.AddRawOperator(new PartitionedTopKCompactOp<TRow, TKey>(
                input, output, partitionOf, order, sortKeyOnly, function, limit, partitionComparer, snapshotCodec, chunkFormat, blockFormat, holdBlocks)
            {
                FingerprintAliasType = legacy,
            });
            return output;
        }

        // §22.7 narrow-key path: a per-operator decision. Take it only when a
        // single-column ORDER BY extractor was plumbed through AND the selection gate
        // (limit threshold by default, or a force override for the §22 A/B gates) says
        // so. Otherwise the whole-row operator is the byte-identical default.
        if (orderKey is not null && PartitionedTopKNarrowingMode.ShouldNarrow(limit))
        {
            builder.AddRawOperator(new PartitionedTopKNarrowOp<TRow, TKey>(
                input, output, partitionOf, order, orderKey, orderDescending, orderNullsFirst,
                function, limit, partitionComparer, snapshotCodec));
        }
        else
        {
            builder.AddRawOperator(new PartitionedTopKOp<TRow, TKey>(
                input, output, partitionOf, order, sortKeyOnly, function, limit, partitionComparer, snapshotCodec));
        }

        return output;
    }

    /// <summary>
    /// Incremental rank-in-output — <c>ROW_NUMBER</c> / <c>RANK</c> /
    /// <c>DENSE_RANK</c> <c>OVER (PARTITION BY p ORDER BY o …)</c> emitted as a
    /// single BIGINT column appended to every row (the general form, not the
    /// <c>… &lt;= k</c> filter of <see cref="PartitionedTopK{TRow,TKey}"/>).
    /// <paramref name="order"/> is the per-partition total order; the appended rank
    /// is a <c>long</c>. <paramref name="sortKeyOnly"/> orders by the ORDER BY keys
    /// alone so <paramref name="function"/> <c>Rank</c> / <c>DenseRank</c> can share
    /// a rank across a tie group (ignored for <c>RowNumber</c>).
    /// </summary>
    public static Stream<ZSet<StructuralRow, Z64>> PartitionedRank<TKey>(
        this CircuitBuilder builder,
        Stream<ZSet<StructuralRow, Z64>> input,
        Func<StructuralRow, TKey> partitionOf,
        IComparer<StructuralRow> order,
        IComparer<StructuralRow> sortKeyOnly,
        RankFunction function,
        IEqualityComparer<TKey>? partitionComparer = null,
        IZSetTraceCodec<StructuralRow, Z64>? snapshotCodec = null)
        where TKey : notnull =>
        PartitionedRank(builder, input, partitionOf, order, sortKeyOnly, function, partitionComparer, snapshotCodec, null, null);

    /// <summary><see cref="PartitionedRank{TKey}(CircuitBuilder, Stream{ZSet{StructuralRow, Z64}}, Func{StructuralRow, TKey}, IComparer{StructuralRow}, IComparer{StructuralRow}, RankFunction, IEqualityComparer{TKey}?, IZSetTraceCodec{StructuralRow, Z64}?)"/>
    /// with its partitions held as blocks (docs/design-flat-trace-state.md §3.29): <paramref name="chunkFormat"/>
    /// (no key, the row) and <paramref name="blockFormat"/> (partition key, the row).</summary>
    internal static Stream<ZSet<StructuralRow, Z64>> PartitionedRank<TKey>(
        this CircuitBuilder builder,
        Stream<ZSet<StructuralRow, Z64>> input,
        Func<StructuralRow, TKey> partitionOf,
        IComparer<StructuralRow> order,
        IComparer<StructuralRow> sortKeyOnly,
        RankFunction function,
        IEqualityComparer<TKey>? partitionComparer,
        IZSetTraceCodec<StructuralRow, Z64>? snapshotCodec,
        Blocks.ITraceBlockFormat? chunkFormat,
        Blocks.ITraceBlockFormat? blockFormat,
        bool holdBlocks = true)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(partitionOf);
        ArgumentNullException.ThrowIfNull(order);
        ArgumentNullException.ThrowIfNull(sortKeyOnly);

        // The structural widener: append the rank as a trailing BIGINT column.
        static StructuralRow Widen(StructuralRow row, long rank)
        {
            var n = row.Count;
            var vs = new object?[n + 1];
            for (var i = 0; i < n; i++)
            {
                vs[i] = row[i];
            }

            vs[n] = rank;
            return new StructuralRow(vs);
        }

        var output = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty);
        builder.AddRawOperator(new PartitionedRankOp<StructuralRow, StructuralRow, TKey>(
            input, output, partitionOf, order, sortKeyOnly, function, Widen, partitionComparer, snapshotCodec, chunkFormat, blockFormat, holdBlocks));
        return output;
    }

    /// <summary>
    /// A global <c>ROW_NUMBER</c> / <c>RANK</c> (no <c>PARTITION BY</c>) in ranges of its ORDER BY keys, one
    /// range per worker (docs/design-bounded-memory.md §5.50, <see cref="RangeRankOp"/>). Null outside a
    /// parallel build or at W ≤ 1: the caller gathers to one worker instead. <paramref name="partitionOf"/>
    /// is the constant key of the rank's single partition (as a gathered rank uses).
    /// </summary>
    internal static Stream<ZSet<StructuralRow, Z64>>? RangeRank(
        this CircuitBuilder builder,
        Stream<ZSet<StructuralRow, Z64>> input,
        Func<StructuralRow, StructuralRow> partitionOf,
        IComparer<StructuralRow> order,
        IComparer<StructuralRow> sortKeyOnly,
        RankFunction function,
        IZSetTraceCodec<StructuralRow, Z64>? snapshotCodec,
        long minRows)
    {
        ArgumentNullException.ThrowIfNull(builder);
        if (function == RankFunction.DenseRank
            || builder.OpenExchange<RangeRankOp.NoBatch>("range-rank-sizes", ExchangePayload.Nothing) is not { } sizes)
        {
            return null;
        }

        var samples = builder.OpenExchange<List<StructuralRow>>("range-rank-samples", builder.HasTransport ? ExchangePayload.Rows(input) : null)!;
        var route = builder.OpenExchange<List<KeyValuePair<StructuralRow, Z64>>>("range-rank-route", builder.HasTransport ? ExchangePayload.WeightedRows(input) : null)!;
        var output = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty);
        builder.AddRawOperator(new RangeRankOp(
            input, output, partitionOf, order, sortKeyOnly, function, WidenRank, snapshotCodec,
            sizes, samples, route, minRows));
        return output;
    }

    // Append the rank as a trailing BIGINT column.
    private static StructuralRow WidenRank(StructuralRow row, long rank)
    {
        var n = row.Count;
        var vs = new object?[n + 1];
        for (var i = 0; i < n; i++)
        {
            vs[i] = row[i];
        }

        vs[n] = rank;
        return new StructuralRow(vs);
    }

    /// <summary>
    /// Incremental partitioned window aggregate — <c>agg(x) OVER (PARTITION BY p
    /// [ORDER BY o RANGE …])</c> emitted as new column(s) appended to every row.
    /// <paramref name="orderValueOf"/> null ⇒ a whole-partition frame;
    /// <paramref name="orderValueOf"/> set with <paramref name="preceding"/> null
    /// ⇒ a running frame; a non-null <paramref name="preceding"/> ⇒ a bounded
    /// RANGE frame (GC-able via <paramref name="frontier"/> for an ascending key).
    /// </summary>
    public static Stream<ZSet<StructuralRow, Z64>> PartitionedWindowAggregate<TKey>(
        this CircuitBuilder builder,
        Stream<ZSet<StructuralRow, Z64>> input,
        Func<StructuralRow, TKey> partitionOf,
        IComparer<StructuralRow> order,
        Func<StructuralRow, long>? orderValueOf,
        long? preceding,
        bool descending,
        IAggregator<StructuralRow, StructuralRow> aggregator,
        int aggCount,
        IEqualityComparer<TKey>? partitionComparer = null,
        IZSetTraceCodec<StructuralRow, Z64>? snapshotCodec = null,
        IFrontier? frontier = null)
        where TKey : notnull =>
        PartitionedWindowAggregate(
            builder, input, partitionOf, order, orderValueOf, preceding, descending, aggregator, aggCount,
            partitionComparer, snapshotCodec, frontier, blockFormat: null, chunkFormat: null);

    /// <summary>As the public overload, with the per-partition input held as blocks when
    /// <paramref name="blockFormat"/> is set (docs/design-flat-trace-state.md §3.13).</summary>
    internal static Stream<ZSet<StructuralRow, Z64>> PartitionedWindowAggregate<TKey>(
        this CircuitBuilder builder,
        Stream<ZSet<StructuralRow, Z64>> input,
        Func<StructuralRow, TKey> partitionOf,
        IComparer<StructuralRow> order,
        Func<StructuralRow, long>? orderValueOf,
        long? preceding,
        bool descending,
        IAggregator<StructuralRow, StructuralRow> aggregator,
        int aggCount,
        IEqualityComparer<TKey>? partitionComparer,
        IZSetTraceCodec<StructuralRow, Z64>? snapshotCodec,
        IFrontier? frontier,
        Blocks.ITraceBlockFormat? blockFormat,
        Blocks.ITraceBlockFormat? chunkFormat = null,
        Func<StructuralRow, bool>? orderIsNull = null,
        bool holdBlocks = true)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(partitionOf);
        ArgumentNullException.ThrowIfNull(order);
        ArgumentNullException.ThrowIfNull(aggregator);

        // The structural widener: append the aggregate columns onto the base row.
        // (The typed compile path will supply a struct-fusing widener instead.)
        StructuralRow Widen(StructuralRow row, Optional<StructuralRow> agg)
        {
            var n = row.Count;
            var vs = new object?[n + aggCount];
            for (var i = 0; i < n; i++)
            {
                vs[i] = row[i];
            }

            if (agg.HasValue)
            {
                var a = agg.Value;
                for (var j = 0; j < aggCount; j++)
                {
                    vs[n + j] = a[j];
                }
            }

            // agg.HasValue is false only for an empty frame (no positive weight) —
            // impossible while the current row is in its own frame; leave NULLs.
            return new StructuralRow(vs);
        }

        return builder.AddPartitionedWindowAggregate<StructuralRow, StructuralRow, StructuralRow, TKey>(
            input, partitionOf, order, orderValueOf, preceding, descending,
            aggregator, Widen, partitionComparer, snapshotCodec, frontier, blockFormat, chunkFormat, orderIsNull, holdBlocks);
    }

    /// <summary>
    /// Incremental partitioned window aggregate over arbitrary (structural or
    /// typed) rows. The aggregator computes the new column(s) over each row's
    /// frame multiset; <paramref name="widen"/> fuses them onto the base row to
    /// produce the widened output row — the sole row-shape-specific seam, which a
    /// typed compile path supplies as a struct-fusing delegate. Frame shape is
    /// chosen exactly as the structural overload (see <paramref name="orderValueOf"/>
    /// / <paramref name="preceding"/>).
    /// </summary>
    public static Stream<ZSet<TOutRow, Z64>> PartitionedWindowAggregate<TInRow, TAgg, TOutRow, TKey>(
        this CircuitBuilder builder,
        Stream<ZSet<TInRow, Z64>> input,
        Func<TInRow, TKey> partitionOf,
        IComparer<TInRow> order,
        Func<TInRow, long>? orderValueOf,
        long? preceding,
        bool descending,
        IAggregator<TInRow, TAgg> aggregator,
        Func<TInRow, Optional<TAgg>, TOutRow> widen,
        IEqualityComparer<TKey>? partitionComparer = null,
        IZSetTraceCodec<TInRow, Z64>? snapshotCodec = null,
        IFrontier? frontier = null,
        Func<TInRow, bool>? orderIsNull = null)
        where TInRow : notnull
        where TAgg : notnull
        where TOutRow : notnull
        where TKey : notnull =>
        builder.AddPartitionedWindowAggregate(
            input, partitionOf, order, orderValueOf, preceding, descending, aggregator, widen,
            partitionComparer, snapshotCodec, frontier, blockFormat: null, chunkFormat: null, orderIsNull);

    private static Stream<ZSet<TOutRow, Z64>> AddPartitionedWindowAggregate<TInRow, TAgg, TOutRow, TKey>(
        this CircuitBuilder builder,
        Stream<ZSet<TInRow, Z64>> input,
        Func<TInRow, TKey> partitionOf,
        IComparer<TInRow> order,
        Func<TInRow, long>? orderValueOf,
        long? preceding,
        bool descending,
        IAggregator<TInRow, TAgg> aggregator,
        Func<TInRow, Optional<TAgg>, TOutRow> widen,
        IEqualityComparer<TKey>? partitionComparer,
        IZSetTraceCodec<TInRow, Z64>? snapshotCodec,
        IFrontier? frontier,
        Blocks.ITraceBlockFormat? blockFormat,
        Blocks.ITraceBlockFormat? chunkFormat,
        Func<TInRow, bool>? orderIsNull = null,
        bool holdBlocks = true)
        where TInRow : notnull
        where TAgg : notnull
        where TOutRow : notnull
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(partitionOf);
        ArgumentNullException.ThrowIfNull(order);
        ArgumentNullException.ThrowIfNull(aggregator);
        ArgumentNullException.ThrowIfNull(widen);

        var output = new Stream<ZSet<TOutRow, Z64>>(ZSet<TOutRow, Z64>.Empty);
        builder.AddRawOperator(new PartitionedWindowAggregateOp<TInRow, TAgg, TOutRow, TKey>(
            input, output, partitionOf, order, orderValueOf, preceding, descending,
            aggregator, widen, partitionComparer, snapshotCodec, frontier, blockFormat, chunkFormat, orderIsNull, holdBlocks));
        return output;
    }

    /// <summary>
    /// Incremental partitioned <c>LAG</c> / <c>LEAD</c> — positional offset
    /// functions (<paramref name="specs"/>) emitted as new column(s) appended to
    /// every row, keyed by <paramref name="partitionOf"/> and ordered by
    /// <paramref name="order"/> (a total order).
    /// </summary>
    public static Stream<ZSet<StructuralRow, Z64>> PartitionedOffset<TKey>(
        this CircuitBuilder builder,
        Stream<ZSet<StructuralRow, Z64>> input,
        Func<StructuralRow, TKey> partitionOf,
        IComparer<StructuralRow> order,
        OffsetSpec<StructuralRow>[] specs,
        IEqualityComparer<TKey>? partitionComparer = null,
        IZSetTraceCodec<StructuralRow, Z64>? snapshotCodec = null)
        where TKey : notnull =>
        PartitionedOffset(builder, input, partitionOf, order, specs, partitionComparer, snapshotCodec, chunkFormat: null, orderPrefix: null, coldFormat: null);

    /// <summary>As the public overload, with the per-partition input in the ordered store when
    /// <paramref name="chunkFormat"/> is set, routed by <paramref name="orderPrefix"/> (a numeric
    /// prefix of the first ORDER BY key, consistent with <paramref name="order"/>; §3.19).</summary>
    internal static Stream<ZSet<StructuralRow, Z64>> PartitionedOffset<TKey>(
        this CircuitBuilder builder,
        Stream<ZSet<StructuralRow, Z64>> input,
        Func<StructuralRow, TKey> partitionOf,
        IComparer<StructuralRow> order,
        OffsetSpec<StructuralRow>[] specs,
        IEqualityComparer<TKey>? partitionComparer,
        IZSetTraceCodec<StructuralRow, Z64>? snapshotCodec,
        Blocks.ITraceBlockFormat? chunkFormat,
        Func<StructuralRow, long>? orderPrefix,
        Blocks.ITraceBlockFormat? coldFormat = null,
        bool holdBlocks = true)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(partitionOf);
        ArgumentNullException.ThrowIfNull(order);
        ArgumentNullException.ThrowIfNull(specs);

        // The structural widener: append the offset columns onto the base row.
        // (The typed compile path supplies a struct-fusing widener instead.)
        StructuralRow Widen(StructuralRow row, object?[] offsetValues)
        {
            var n = row.Count;
            var vs = new object?[n + offsetValues.Length];
            for (var i = 0; i < n; i++)
            {
                vs[i] = row[i];
            }

            for (var j = 0; j < offsetValues.Length; j++)
            {
                vs[n + j] = offsetValues[j];
            }

            return new StructuralRow(vs);
        }

        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        var output = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty);
        builder.AddRawOperator(new PartitionedOffsetOp<StructuralRow, StructuralRow, TKey>(
            input, output, partitionOf, order, specs, Widen, partitionComparer, snapshotCodec, chunkFormat, orderPrefix, coldFormat, holdBlocks));
        return output;
    }

    /// <summary>
    /// Incremental partitioned offset functions over arbitrary (structural or
    /// typed) rows. <paramref name="specs"/> read each offset column's value from
    /// the positionally-selected row; <paramref name="widen"/> fuses those values
    /// onto the base row — the sole row-shape-specific seam, which a typed compile
    /// path supplies as a struct-fusing delegate.
    /// </summary>
    public static Stream<ZSet<TOutRow, Z64>> PartitionedOffset<TInRow, TOutRow, TKey>(
        this CircuitBuilder builder,
        Stream<ZSet<TInRow, Z64>> input,
        Func<TInRow, TKey> partitionOf,
        IComparer<TInRow> order,
        OffsetSpec<TInRow>[] specs,
        Func<TInRow, object?[], TOutRow> widen,
        IEqualityComparer<TKey>? partitionComparer = null,
        IZSetTraceCodec<TInRow, Z64>? snapshotCodec = null)
        where TInRow : notnull
        where TOutRow : notnull
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(partitionOf);
        ArgumentNullException.ThrowIfNull(order);
        ArgumentNullException.ThrowIfNull(specs);
        ArgumentNullException.ThrowIfNull(widen);

        var output = new Stream<ZSet<TOutRow, Z64>>(ZSet<TOutRow, Z64>.Empty);
        builder.AddRawOperator(new PartitionedOffsetOp<TInRow, TOutRow, TKey>(
            input, output, partitionOf, order, specs, widen, partitionComparer, snapshotCodec));
        return output;
    }

    /// <summary>
    /// Index a flat Z-set stream by a key-extraction function. The key
    /// extractor is applied tick-by-tick and results in an indexed Z-set
    /// stream with the same weights.
    /// </summary>
    public static Stream<IndexedZSet<TKey, TRow, TWeight>> IndexBy<TKey, TRow, TWeight>(
        this CircuitBuilder builder,
        Stream<ZSet<TRow, TWeight>> input,
        Func<TRow, TKey> keyOf)
        where TKey : notnull
        where TRow : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(keyOf);

        // The indexed delta's builder: block backed past the in-step spill threshold, when the consumer
        // gave this stream a block format (D4, docs/design-bounded-memory.md §5.22).
        Stream<IndexedZSet<TKey, TRow, TWeight>>? output = null;
        var probe = IndexedZSetBuilder<TKey, TRow, TWeight>.ProbeFor(keyOf);
        output = builder.Apply(input, z =>
        {
            var b = Blocks.DeltaSpillGroups.For<TKey, TRow, TWeight>(output!.DeltaFormat);
            foreach (var (row, w) in z)
            {
                b.AddKeyed(probe, keyOf, row, row, w);
            }

            return b.Build();
        });
        return output;
    }

    /// <summary>
    /// Rekey a flat Z-set by extracting a group key and a per-row value,
    /// producing an indexed Z-set ready for aggregation. Weight is preserved.
    /// </summary>
    public static Stream<IndexedZSet<TKey, TValue, TWeight>> GroupProject<TKey, TRow, TValue, TWeight>(
        this CircuitBuilder builder,
        Stream<ZSet<TRow, TWeight>> input,
        Func<TRow, TKey> keyOf,
        Func<TRow, TValue> valueOf)
        where TKey : notnull
        where TRow : notnull
        where TValue : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(keyOf);
        ArgumentNullException.ThrowIfNull(valueOf);

        Stream<IndexedZSet<TKey, TValue, TWeight>>? output = null;
        var probe = IndexedZSetBuilder<TKey, TValue, TWeight>.ProbeFor(keyOf);
        output = builder.Apply(input, z =>
        {
            var b = Blocks.DeltaSpillGroups.For<TKey, TValue, TWeight>(output!.DeltaFormat);
            foreach (var (row, w) in z)
            {
                b.AddKeyed(probe, keyOf, row, valueOf(row), w);
            }

            return b.Build();
        });
        return output;
    }

    /// <summary>
    /// <see cref="GroupProject{TKey,TRow,TValue,TWeight}"/> with a fused pointwise pre-step:
    /// <paramref name="map"/> rewrites each input row, or drops it by returning
    /// <see langword="null"/>, in the same pass that keys it. The flat Z-set a separate
    /// map/filter operator would build between the two is never materialised.
    /// </summary>
    /// <remarks>
    /// Equivalent to a map/filter followed by <c>GroupProject</c>: the map is a pure row
    /// function, and summing two input rows' weights before or after mapping them to the
    /// same row gives the same indexed Z-set (Z-set addition is associative and
    /// commutative; the builder consolidates either way).
    /// </remarks>
    public static Stream<IndexedZSet<TKey, TValue, TWeight>> MapFilterGroupProject<TKey, TIn, TRow, TValue, TWeight>(
        this CircuitBuilder builder,
        Stream<ZSet<TIn, TWeight>> input,
        Func<TIn, TRow?> map,
        Func<TRow, TKey> keyOf,
        Func<TRow, TValue> valueOf)
        where TKey : notnull
        where TIn : notnull
        where TRow : class
        where TValue : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(map);
        ArgumentNullException.ThrowIfNull(keyOf);
        ArgumentNullException.ThrowIfNull(valueOf);

        Stream<IndexedZSet<TKey, TValue, TWeight>>? output = null;
        var probe = IndexedZSetBuilder<TKey, TValue, TWeight>.ProbeFor(keyOf);
        output = builder.Apply(input, z =>
        {
            var b = Blocks.DeltaSpillGroups.For<TKey, TValue, TWeight>(output!.DeltaFormat);
            foreach (var (row, w) in z)
            {
                if (map(row) is { } mapped)
                {
                    b.AddKeyed(probe, keyOf, mapped, valueOf(mapped), w);
                }
            }

            return b.Build();
        });
        return output;
    }

    /// <summary>
    /// <see cref="GroupProject{TKey,TRow,TValue,TWeight}"/> keyed by a fused pointwise
    /// pre-step that rewrites each row or drops it (<c>Keep = false</c>), the row becoming
    /// the value. The struct-friendly sibling of
    /// <see cref="MapFilterGroupProject{TKey,TIn,TRow,TValue,TWeight}"/>, shaped like the
    /// typed compiler's fused step delegates. Exact for the same reason.
    /// </summary>
    public static Stream<IndexedZSet<TKey, TRow, TWeight>> StepGroupProject<TKey, TIn, TRow, TWeight>(
        this CircuitBuilder builder,
        Stream<ZSet<TIn, TWeight>> input,
        Func<TIn, (bool Keep, TRow Row)> step,
        Func<TRow, TKey> keyOf)
        where TKey : notnull
        where TIn : notnull
        where TRow : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(step);
        ArgumentNullException.ThrowIfNull(keyOf);

        Stream<IndexedZSet<TKey, TRow, TWeight>>? output = null;
        var probe = IndexedZSetBuilder<TKey, TRow, TWeight>.ProbeFor(keyOf);
        output = builder.Apply(input, z =>
        {
            var b = Blocks.DeltaSpillGroups.For<TKey, TRow, TWeight>(output!.DeltaFormat);
            foreach (var (row, w) in z)
            {
                var (keep, mapped) = step(row);
                if (keep)
                {
                    b.AddKeyed(probe, keyOf, mapped, mapped, w);
                }
            }

            return b.Build();
        });
        return output;
    }

    /// <summary>
    /// Incremental inner equi-join. Both inputs must already be indexed on
    /// the shared key. <paramref name="combine"/> produces the output row
    /// from the join key, the left row and the right row.
    /// </summary>
    public static Stream<ZSet<TOut, TWeight>> IncrementalInnerJoin<TKey, TLeft, TRight, TOut, TWeight>(
        this CircuitBuilder builder,
        Stream<IndexedZSet<TKey, TLeft, TWeight>> left,
        Stream<IndexedZSet<TKey, TRight, TWeight>> right,
        Func<TKey, TLeft, TRight, TOut> combine,
        IIndexedZSetTraceCodec<TKey, TLeft, TWeight>? leftSnapshotCodec = null,
        IIndexedZSetTraceCodec<TKey, TRight, TWeight>? rightSnapshotCodec = null,
        IFrontier? frontier = null,
        Func<TKey, long>? monotoneKey = null,
        Func<TOut, bool>? residual = null)
        where TKey : notnull
        where TLeft : notnull
        where TRight : notnull
        where TOut : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(left);
        ArgumentNullException.ThrowIfNull(right);
        ArgumentNullException.ThrowIfNull(combine);

        var output = new Stream<ZSet<TOut, TWeight>>(ZSet<TOut, TWeight>.Empty);
        builder.AddRawOperator(
            new IncrementalJoinOp<TKey, TLeft, TRight, TOut, TWeight>(
                left, right, output, combine, leftSnapshotCodec, rightSnapshotCodec, frontier, monotoneKey, residual));
        return output;
    }

    /// <summary>
    /// The structural inner join with both traces held as reference-free blocks
    /// (<see cref="Blocks.BlockedJoinOp"/>, docs/design-flat-trace-state.md §3). The output row is
    /// the left value's cells then the right value's, built by <paramref name="row"/>.
    /// </summary>
    internal static Stream<ZSet<StructuralRow, Z64>> BlockedInnerJoin(
        this CircuitBuilder builder,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> left,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> right,
        Blocks.ITraceBlockFormat leftFormat,
        Blocks.ITraceBlockFormat rightFormat,
        Func<object?[], StructuralRow> row,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? leftSnapshotCodec = null,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? rightSnapshotCodec = null,
        IFrontier? frontier = null,
        Func<StructuralRow, long>? monotoneKey = null,
        Func<IReadOnlyList<object?>, bool>? residual = null,
        Blocks.BlockedJoinOutput outputMode = Blocks.BlockedJoinOutput.Concat)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var output = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty);
        builder.AddRawOperator(new Blocks.BlockedJoinOp(
            left, right, output, leftFormat, rightFormat, row, leftSnapshotCodec, rightSnapshotCodec, frontier, monotoneKey, residual, outputMode));
        return output;
    }

    /// <summary>
    /// Build a <b>shared</b> indexed arrangement over an already-indexed Z-set
    /// delta stream: one <see cref="ArrangeOp{TKey,TValue,TWeight}"/> integrates
    /// the stream into a single trace whose post-tick integral many downstream
    /// joins read via <see cref="IncrementalInnerJoinSharedRight{TKey,TLeft,TRight,TOut,TWeight}"/>,
    /// instead of each join owning and re-integrating a private right trace
    /// (docs/design-row-representation.md §6.2). Register the arrangement before
    /// its consumers (the normal bottom-up build order does this) so each
    /// consumer reads the "after" integral in the same tick.
    /// </summary>
    internal static IArrangement<TKey, TValue, TWeight> Arrange<TKey, TValue, TWeight>(
        this CircuitBuilder builder,
        Stream<IndexedZSet<TKey, TValue, TWeight>> input)
        where TKey : notnull
        where TValue : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);

        var op = new ArrangeOp<TKey, TValue, TWeight>(input);
        builder.AddRawOperator(op);
        return op;
    }

    /// <summary>
    /// Incremental inner equi-join whose RIGHT side is a <b>shared</b>
    /// <see cref="IArrangement{TKey,TValue,TWeight}"/> (built by
    /// <see cref="Arrange{TKey,TValue,TWeight}"/>) rather than a private trace.
    /// <paramref name="rightDelta"/> is the same indexed delta stream the
    /// arrangement consumes (used for the <c>L_{t-1} ⋈ dr</c> pass); the
    /// arrangement supplies the integrated <c>R_t</c>. Output is identical to
    /// <see cref="IncrementalInnerJoin{TKey,TLeft,TRight,TOut,TWeight}"/> over
    /// the same inputs.
    /// </summary>
    internal static Stream<ZSet<TOut, TWeight>> IncrementalInnerJoinSharedRight<TKey, TLeft, TRight, TOut, TWeight>(
        this CircuitBuilder builder,
        Stream<IndexedZSet<TKey, TLeft, TWeight>> left,
        Stream<IndexedZSet<TKey, TRight, TWeight>> rightDelta,
        IArrangement<TKey, TRight, TWeight> rightArrangement,
        Func<TKey, TLeft, TRight, TOut> combine,
        Func<TOut, bool>? residual = null)
        where TKey : notnull
        where TLeft : notnull
        where TRight : notnull
        where TOut : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(left);
        ArgumentNullException.ThrowIfNull(rightDelta);
        ArgumentNullException.ThrowIfNull(rightArrangement);
        ArgumentNullException.ThrowIfNull(combine);

        var output = new Stream<ZSet<TOut, TWeight>>(ZSet<TOut, TWeight>.Empty);
        builder.AddRawOperator(
            new IncrementalJoinSharedRightOp<TKey, TLeft, TRight, TOut, TWeight>(
                left, rightDelta, rightArrangement, output, combine, residual));
        return output;
    }

    /// <summary>
    /// Incremental LEFT OUTER equi-join. Behaves like
    /// <see cref="IncrementalInnerJoin{TKey,TLeft,TRight,TOut,TWeight}"/> on
    /// keys with a right-side match, and emits a NULL-padded row (produced by
    /// <paramref name="nullPadCombine"/>) for every left row whose key has
    /// no right-side match. Match-status flips correctly retract / emit
    /// NULL-padded rows under retractions.
    /// </summary>
    public static Stream<ZSet<TOut, TWeight>> IncrementalLeftJoin<TKey, TLeft, TRight, TOut, TWeight>(
        this CircuitBuilder builder,
        Stream<IndexedZSet<TKey, TLeft, TWeight>> left,
        Stream<IndexedZSet<TKey, TRight, TWeight>> right,
        Func<TKey, TLeft, TRight, TOut> joinCombine,
        Func<TKey, TLeft, TOut> nullPadCombine,
        IIndexedZSetTraceCodec<TKey, TLeft, TWeight>? leftSnapshotCodec = null,
        IIndexedZSetTraceCodec<TKey, TRight, TWeight>? rightSnapshotCodec = null,
        IFrontier? frontier = null,
        Func<TKey, long>? monotoneKey = null)
        where TKey : notnull
        where TLeft : notnull
        where TRight : notnull
        where TOut : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(left);
        ArgumentNullException.ThrowIfNull(right);
        ArgumentNullException.ThrowIfNull(joinCombine);
        ArgumentNullException.ThrowIfNull(nullPadCombine);

        var output = new Stream<ZSet<TOut, TWeight>>(ZSet<TOut, TWeight>.Empty);
        builder.AddRawOperator(
            new IncrementalLeftJoinOp<TKey, TLeft, TRight, TOut, TWeight>(
                left, right, output, joinCombine, nullPadCombine,
                leftSnapshotCodec, rightSnapshotCodec, frontier, monotoneKey));
        return output;
    }

    /// <summary>
    /// Incremental FULL OUTER equi-join. Behaves like
    /// <see cref="IncrementalLeftJoin{TKey,TLeft,TRight,TOut,TWeight}"/> for the
    /// inner + left-preserved rows, and additionally emits a NULL-padded-left
    /// row (produced by <paramref name="nullPadLeftCombine"/>) for every right
    /// row whose key has no left-side match. Match-status flips on either side
    /// correctly retract / emit the affected NULL-padded rows.
    /// </summary>
    public static Stream<ZSet<TOut, TWeight>> IncrementalFullJoin<TKey, TLeft, TRight, TOut, TWeight>(
        this CircuitBuilder builder,
        Stream<IndexedZSet<TKey, TLeft, TWeight>> left,
        Stream<IndexedZSet<TKey, TRight, TWeight>> right,
        Func<TKey, TLeft, TRight, TOut> joinCombine,
        Func<TKey, TLeft, TOut> nullPadRightCombine,
        Func<TKey, TRight, TOut> nullPadLeftCombine,
        IIndexedZSetTraceCodec<TKey, TLeft, TWeight>? leftSnapshotCodec = null,
        IIndexedZSetTraceCodec<TKey, TRight, TWeight>? rightSnapshotCodec = null,
        IFrontier? frontier = null,
        Func<TKey, long>? monotoneKey = null)
        where TKey : notnull
        where TLeft : notnull
        where TRight : notnull
        where TOut : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(left);
        ArgumentNullException.ThrowIfNull(right);
        ArgumentNullException.ThrowIfNull(joinCombine);
        ArgumentNullException.ThrowIfNull(nullPadRightCombine);
        ArgumentNullException.ThrowIfNull(nullPadLeftCombine);

        var output = new Stream<ZSet<TOut, TWeight>>(ZSet<TOut, TWeight>.Empty);
        builder.AddRawOperator(
            new IncrementalFullJoinOp<TKey, TLeft, TRight, TOut, TWeight>(
                left, right, output, joinCombine, nullPadRightCombine, nullPadLeftCombine,
                leftSnapshotCodec, rightSnapshotCodec, frontier, monotoneKey));
        return output;
    }

    /// <summary>The structural incremental aggregate with its input trace held as blocks
    /// (<see cref="Blocks.BlockedGroupTrace"/>, docs/design-flat-trace-state.md §3.4).</summary>
    internal static Stream<ZSet<(StructuralRow Key, StructuralRow Value), Z64>> BlockedAggregate(
        this CircuitBuilder builder,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> input,
        IAggregator<StructuralRow, StructuralRow> aggregator,
        Blocks.ITraceBlockFormat format,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? snapshotCodec,
        IFrontier? frontier,
        Func<StructuralRow, long>? monotoneKey)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var output = new Stream<ZSet<(StructuralRow, StructuralRow), Z64>>(ZSet<(StructuralRow, StructuralRow), Z64>.Empty);
        builder.AddRawOperator(new IncrementalAggregateOp<StructuralRow, StructuralRow, StructuralRow>(
            input, output, aggregator, snapshotCodec, frontier, monotoneKey, new Blocks.BlockedGroupTrace(format),
            canonicalOrder: StructuralRowComparer.Instance));
        return output;
    }

    /// <summary>As <see cref="BlockedAggregate"/>, with the (key, aggregate) → row flatten fused into
    /// the operator, whose rows go through the output stream's delta builder (block backed past the
    /// step-spill threshold; docs/design-bounded-memory.md §5.25).</summary>
    internal static Stream<ZSet<StructuralRow, Z64>> BlockedAggregateRows(
        this CircuitBuilder builder,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> input,
        IAggregator<StructuralRow, StructuralRow> aggregator,
        Blocks.ITraceBlockFormat format,
        Func<StructuralRow, StructuralRow, StructuralRow> flatten,
        object? rowFormat,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? snapshotCodec,
        IFrontier? frontier,
        Func<StructuralRow, long>? monotoneKey)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var rows = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty) { DeltaFormat = rowFormat };
        builder.AddRawOperator(new IncrementalAggregateOp<StructuralRow, StructuralRow, StructuralRow>(
            input, rows, flatten, aggregator, snapshotCodec, frontier, monotoneKey, new Blocks.BlockedGroupTrace(format),
            canonicalOrder: StructuralRowComparer.Instance));

        // The flatten's slot: the circuit keeps the unfused shape (operator indexes, and the snapshot's
        // operator fingerprint), so a checkpoint restores across fused and unfused circuits.
        var output = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty) { DeltaFormat = rowFormat };
        builder.AddRawOperator(new Circuit.Operators.FusedSlotOp<ZSet<StructuralRow, Z64>>(
            rows, output, typeof(Circuit.Operators.ApplyOp<ZSet<(StructuralRow, StructuralRow), Z64>, ZSet<StructuralRow, Z64>>)));
        return output;
    }

    /// <summary>The structural LEFT OUTER join with both sides' traces held as blocks
    /// (<see cref="Blocks.BlockedGroupTrace"/>, docs/design-flat-trace-state.md §3.3).</summary>
    internal static Stream<ZSet<StructuralRow, Z64>> BlockedLeftJoin(
        this CircuitBuilder builder,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> left,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> right,
        Func<StructuralRow, StructuralRow, StructuralRow, StructuralRow> joinCombine,
        Func<StructuralRow, StructuralRow, StructuralRow> nullPadCombine,
        Blocks.ITraceBlockFormat leftFormat,
        Blocks.ITraceBlockFormat rightFormat,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? leftSnapshotCodec,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? rightSnapshotCodec,
        IFrontier? frontier,
        Func<StructuralRow, long>? monotoneKey,
        Func<StructuralRow, StructuralRow, StructuralRow, bool>? residual = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var output = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty);
        builder.AddRawOperator(
            new IncrementalLeftJoinOp<StructuralRow, StructuralRow, StructuralRow, StructuralRow, Z64>(
                left, right, output, joinCombine, nullPadCombine, leftSnapshotCodec, rightSnapshotCodec, frontier, monotoneKey,
                new Blocks.BlockedGroupTrace(leftFormat), new Blocks.BlockedGroupTrace(rightFormat), residual));
        return output;
    }

    /// <summary>A run of LEFT joins against small dimensions as one operator
    /// (<see cref="StarLeftJoinOp"/>, docs/design-bounded-memory.md §5.48).</summary>
    internal static Stream<ZSet<StructuralRow, Z64>> StarLeftJoin(
        this CircuitBuilder builder,
        Stream<ZSet<StructuralRow, Z64>> fact,
        Func<StructuralRow, StructuralRow?>? pre,
        Func<StructuralRow, StructuralRow> tupleOf,
        StarMember[] members,
        Func<StructuralRow, StructuralRow?[], StructuralRow> build,
        IGroupTrace<StructuralRow, StructuralRow, Z64> factTrace,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? factCodec)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var output = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty);
        builder.AddRawOperator(new StarLeftJoinOp(fact, pre, tupleOf, members, build, factTrace, factCodec, output));
        return output;
    }

    /// <summary>The structural LEFT OUTER join with a residual ON conjunct, managed traces
    /// (docs/design-flat-trace-state.md §3.30).</summary>
    internal static Stream<ZSet<StructuralRow, Z64>> ResidualLeftJoin(
        this CircuitBuilder builder,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> left,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> right,
        Func<StructuralRow, StructuralRow, StructuralRow, StructuralRow> joinCombine,
        Func<StructuralRow, StructuralRow, StructuralRow> nullPadCombine,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? leftSnapshotCodec,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? rightSnapshotCodec,
        IFrontier? frontier,
        Func<StructuralRow, long>? monotoneKey,
        Func<StructuralRow, StructuralRow, StructuralRow, bool> residual)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var output = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty);
        builder.AddRawOperator(
            new IncrementalLeftJoinOp<StructuralRow, StructuralRow, StructuralRow, StructuralRow, Z64>(
                left, right, output, joinCombine, nullPadCombine, leftSnapshotCodec, rightSnapshotCodec, frontier, monotoneKey,
                residual: residual));
        return output;
    }

    /// <summary>The structural FULL OUTER join with both sides' traces held as blocks.</summary>
    internal static Stream<ZSet<StructuralRow, Z64>> BlockedFullJoin(
        this CircuitBuilder builder,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> left,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> right,
        Func<StructuralRow, StructuralRow, StructuralRow, StructuralRow> joinCombine,
        Func<StructuralRow, StructuralRow, StructuralRow> nullPadRightCombine,
        Func<StructuralRow, StructuralRow, StructuralRow> nullPadLeftCombine,
        Blocks.ITraceBlockFormat leftFormat,
        Blocks.ITraceBlockFormat rightFormat,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? leftSnapshotCodec,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? rightSnapshotCodec,
        IFrontier? frontier,
        Func<StructuralRow, long>? monotoneKey,
        Func<StructuralRow, StructuralRow, StructuralRow, bool>? residual = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var output = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty);
        builder.AddRawOperator(
            new IncrementalFullJoinOp<StructuralRow, StructuralRow, StructuralRow, StructuralRow, Z64>(
                left, right, output, joinCombine, nullPadRightCombine, nullPadLeftCombine, leftSnapshotCodec, rightSnapshotCodec,
                frontier, monotoneKey, new Blocks.BlockedGroupTrace(leftFormat), new Blocks.BlockedGroupTrace(rightFormat), residual));
        return output;
    }

    /// <summary>The structural FULL OUTER join with a residual ON conjunct, managed traces
    /// (docs/design-flat-trace-state.md §3.30).</summary>
    internal static Stream<ZSet<StructuralRow, Z64>> ResidualFullJoin(
        this CircuitBuilder builder,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> left,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> right,
        Func<StructuralRow, StructuralRow, StructuralRow, StructuralRow> joinCombine,
        Func<StructuralRow, StructuralRow, StructuralRow> nullPadRightCombine,
        Func<StructuralRow, StructuralRow, StructuralRow> nullPadLeftCombine,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? leftSnapshotCodec,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? rightSnapshotCodec,
        IFrontier? frontier,
        Func<StructuralRow, long>? monotoneKey,
        Func<StructuralRow, StructuralRow, StructuralRow, bool> residual)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var output = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty);
        builder.AddRawOperator(
            new IncrementalFullJoinOp<StructuralRow, StructuralRow, StructuralRow, StructuralRow, Z64>(
                left, right, output, joinCombine, nullPadRightCombine, nullPadLeftCombine, leftSnapshotCodec, rightSnapshotCodec,
                frontier, monotoneKey, residual: residual));
        return output;
    }

    /// <summary>
    /// Incremental per-group aggregate. Input is an indexed Z-set (keyed by
    /// the GROUP BY columns); output is a flat Z-set of (key, aggregateValue)
    /// rows with correct retraction semantics.
    /// </summary>
    public static Stream<ZSet<(TKey Key, TOut Value), Z64>> IncrementalAggregate<TKey, TValue, TOut>(
        this CircuitBuilder builder,
        Stream<IndexedZSet<TKey, TValue, Z64>> input,
        IAggregator<TValue, TOut> aggregator,
        IIndexedZSetTraceCodec<TKey, TValue, Z64>? snapshotCodec = null,
        IFrontier? frontier = null,
        Func<TKey, long>? monotoneKey = null)
        where TKey : notnull
        where TValue : notnull
        where TOut : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(aggregator);

        var output = new Stream<ZSet<(TKey, TOut), Z64>>(ZSet<(TKey, TOut), Z64>.Empty);
        builder.AddRawOperator(
            new IncrementalAggregateOp<TKey, TValue, TOut>(
                input, output, aggregator, snapshotCodec, frontier, monotoneKey));
        return output;
    }

    /// <summary>
    /// Trace-free per-group aggregate for linear aggregators (COUNT/SUM/AVG and
    /// COUNT(DISTINCT) via per-value weights): same output contract as
    /// <see cref="IncrementalAggregate{TKey,TValue,TOut}"/>, but keeps only per-group
    /// running state instead of integrating every input row
    /// (docs/design-state-representation.md §4G). Snapshotting needs a codec with
    /// keyed-blob support.
    /// </summary>
    public static Stream<ZSet<(TKey Key, TOut Value), Z64>> LinearAggregate<TKey, TValue, TOut>(
        this CircuitBuilder builder,
        Stream<IndexedZSet<TKey, TValue, Z64>> input,
        ILinearAggregator<TValue, TOut> aggregator,
        IIndexedZSetTraceCodec<TKey, TValue, Z64>? snapshotCodec = null,
        IFrontier? frontier = null,
        Func<TKey, long>? monotoneKey = null)
        where TKey : notnull
        where TValue : notnull
        where TOut : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(aggregator);

        var output = new Stream<ZSet<(TKey, TOut), Z64>>(ZSet<(TKey, TOut), Z64>.Empty);
        builder.AddRawOperator(
            new LinearAggregateOp<TKey, TValue, TOut>(
                input, output, aggregator, snapshotCodec, frontier, monotoneKey));
        return output;
    }
}
