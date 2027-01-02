// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using DbspNet.Sql.Compiler;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Arrow;

/// <summary>
/// Arrow boundary for a <see cref="CompiledQuery"/>. Output materialises
/// the current Z-set delta into an Arrow <see cref="RecordBatch"/> plus a
/// parallel weights array. Input ingests an Arrow batch into a
/// <see cref="TableInput"/>, expanding rows by their (signed) weight.
/// </summary>
/// <remarks>
/// <para>Conversion is column-major: each column is walked in a single tight
/// typed loop with type-dispatch hoisted out of the per-row inner loop.</para>
/// <para>VARCHAR stays UTF-8 end to end (docs/design-connectors.md, G5). Ingest takes a
/// <see cref="StringDecoding"/>; the default, <see cref="StringDecoding.Copy"/>, copies each
/// cell's bytes into an array it owns, so the batch may be disposed after the call and no retained
/// row pins it. <see cref="StringDecoding.Arena"/> suits bulk loads where nearly every row
/// survives; <see cref="StringDecoding.Alias"/> hands the batch's buffers to the engine.</para>
/// </remarks>
public static class ArrowExtensions
{
    // What a caller that passes no StringDecoding gets: Copy, chosen on ivm-bench
    // (docs/design-connectors.md, G5 "Measured"). Alias is never a process default, since ingest
    // buffers may be native-backed.
    private const StringDecoding DefaultIngestStrings = StringDecoding.Copy;

    /// <summary>
    /// Materialise the query's current output Z-set as an Arrow batch plus a
    /// parallel weights array. <c>weights[i]</c> is the multiplicity of
    /// row <c>i</c> in the underlying Z-set; positive for inserts, negative
    /// for retractions.
    /// </summary>
    public static ArrowDelta ToArrowDelta(this CompiledQuery query)
    {
        ArgumentNullException.ThrowIfNull(query);
        // Deltas carry signed weights that the consumer interprets — never expand.
        return BuildArrow(query.OutputSchema, query.Current, expandByWeight: false);
    }

    /// <summary>
    /// Materialise the query's full current <b>view</b> (every delta integrated so far)
    /// as an Arrow batch for a truncate-mode sink — the mirror of <see cref="ToArrowDelta"/>.
    /// A row whose view multiplicity is <c>w</c> is emitted <c>w</c> times, so a bag view
    /// (e.g. under <c>UNION ALL</c>) writes the correct number of rows; a set view (after
    /// DISTINCT/aggregation) is unchanged. The returned <c>Weights</c> are therefore all
    /// <c>1</c>. Requires the query to have been compiled with
    /// <see cref="DbspNet.Sql.Compiler.CompileOptions.StoredOutput"/> (throws otherwise,
    /// via <see cref="CompiledQuery.CurrentView"/>).
    /// </summary>
    public static ArrowDelta ToArrowView(this CompiledQuery query)
    {
        ArgumentNullException.ThrowIfNull(query);
        return BuildArrow(query.OutputSchema, query.CurrentView, expandByWeight: true);
    }

    /// <summary>
    /// Materialise an arbitrary integrated view (schema + Z-set) as an Arrow batch for a
    /// truncate-mode sink, expanding each row by its multiplicity — the shape used by a
    /// multi-output program's <c>ProgramOutput</c>. See <see cref="ToArrowView(CompiledQuery)"/>.
    /// </summary>
    public static ArrowDelta ToArrowView(
        SqlSchema schema,
        DbspNet.Core.Collections.ZSet<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64> view)
    {
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(view);
        return BuildArrow(schema, view, expandByWeight: true);
    }

    /// <summary>
    /// A net change shaped for a changelog sink: one Arrow row per changed copy, so a row whose
    /// weight is <c>w</c> appears <c>|w|</c> times, each with weight <c>+1</c> (an insert) or
    /// <c>-1</c> (a delete). A changelog that wrote one row per distinct row would lose the
    /// multiplicity of a bag view.
    /// </summary>
    public static ArrowDelta ToArrowChangelog(
        SqlSchema schema,
        DbspNet.Core.Collections.ZSet<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64> changes)
    {
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(changes);
        var rows = new List<object>(changes.Count);
        var signs = new List<long>(changes.Count);
        foreach (var (row, weight) in changes)
        {
            var w = weight.Value;
            var sign = Math.Sign(w);
            for (var k = Math.Abs(w); k > 0; k--)
            {
                rows.Add(row);
                signs.Add(sign);
            }
        }

        return AssembleRows(schema, rows, [.. signs]);
    }

    /// <summary>
    /// A net change to an integrated view, shaped for an incremental (Delta-style) sink:
    /// <c>Inserts</c> carries one row per added copy (a row with weight <c>w &gt; 0</c> is
    /// emitted <c>w</c> times), <c>InsertKeys</c>[i] is that row's equality key (the
    /// <see cref="DbspNet.Core.Collections.StructuralRow"/> itself), and <c>Deletes</c> names
    /// each row whose multiplicity fell, with the number of copies to remove.
    /// </summary>
    public static ArrowChanges ToArrowChanges(
        SqlSchema schema,
        DbspNet.Core.Collections.ZSet<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64> changes)
    {
        ArgumentNullException.ThrowIfNull(changes);
        return ToArrowChanges(schema, changes, changes.Count);
    }

    /// <summary>As <see cref="ToArrowChanges(SqlSchema, DbspNet.Core.Collections.ZSet{DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64})"/>,
    /// from any enumeration of distinct rows and weights (a view streamed without forming it).</summary>
    public static ArrowChanges ToArrowChanges(
        SqlSchema schema,
        IEnumerable<KeyValuePair<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64>> changes,
        int capacity = 0)
    {
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(changes);
        // The inserted rows are kept anyway (they are InsertKeys), so the Arrow columns are built
        // straight from them — no boxed per-column staging copy (docs/design-chunked-deltas.md §8).
        var keys = new List<object>(capacity);
        var deletes = new List<(object Key, long Count)>();
        foreach (var (row, weight) in changes)
        {
            var w = weight.Value;
            if (w < 0)
            {
                deletes.Add((row, -w));
                continue;
            }

            for (long k = 0; k < w; k++)
            {
                keys.Add(row);
            }
        }

        var ones = new long[keys.Count];
        System.Array.Fill(ones, 1L);
        return new ArrowChanges(AssembleRows(schema, keys, ones).Rows, keys, deletes);
    }

    private static ArrowDelta BuildArrow(
        SqlSchema schema,
        DbspNet.Core.Collections.ZSet<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64> zset,
        bool expandByWeight)
    {
        var columnCount = schema.Count;

        if (!expandByWeight)
        {
            // Delta path: one Arrow row per distinct Z-set row, carrying its signed weight.
            var rowCount = zset.Count;
            var rows = new List<object>(rowCount);
            var weights = new long[rowCount];
            foreach (var (row, weight) in zset)
            {
                weights[rows.Count] = weight.Value;
                rows.Add(row);
            }

            return AssembleRows(schema, rows, weights);
        }

        return ExpandView(schema, zset, zset.Count);
    }

    /// <summary>As <see cref="ToArrowView(SqlSchema, DbspNet.Core.Collections.ZSet{DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64})"/>,
    /// from any enumeration of distinct rows and weights (a view streamed without caching it formed).</summary>
    internal static ArrowDelta ToArrowView(
        SqlSchema schema,
        IEnumerable<KeyValuePair<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64>> view)
    {
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(view);
        return ExpandView(schema, view, 0);
    }

    // View path: emit each row w times (its view multiplicity). A materialized view
    // never carries a non-positive accumulated weight, so those are dropped.
    private static ArrowDelta ExpandView(
        SqlSchema schema,
        IEnumerable<KeyValuePair<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64>> view,
        int capacity)
    {
        var expanded = new List<object>(capacity);
        foreach (var (row, weight) in view)
        {
            var w = weight.Value;
            if (w <= 0)
            {
                continue;
            }

            for (long k = 0; k < w; k++)
            {
                expanded.Add(row);
            }
        }

        var ones = new long[expanded.Count];
        System.Array.Fill(ones, 1L);
        return AssembleRows(schema, expanded, ones);
    }

    // Each Arrow column built straight from the rows.
    internal static ArrowDelta AssembleRows(SqlSchema schema, IReadOnlyList<object> rows, long[] weights)
    {
        var arrays = new IArrowArray[schema.Count];
        for (var c = 0; c < schema.Count; c++)
        {
            arrays[c] = ArrowColumns.Build(schema[c].Type, rows, c);
        }

        var arrowSchema = ArrowSchemaBridge.ToArrow(schema);
        return new ArrowDelta(new RecordBatch(arrowSchema, arrays, rows.Count), weights);
    }

    private static ArrowDelta Assemble(SqlSchema schema, object?[][] perColumn, long[] weights, int rowCount)
    {
        var arrays = new IArrowArray[schema.Count];
        for (var c = 0; c < schema.Count; c++)
        {
            arrays[c] = ArrowColumns.Build(schema[c].Type, perColumn[c]);
        }

        var arrowSchema = ArrowSchemaBridge.ToArrow(schema);
        return new ArrowDelta(new RecordBatch(arrowSchema, arrays, rowCount), weights);
    }

    /// <summary>
    /// Push every row of an Arrow <see cref="RecordBatch"/> as an insert
    /// (weight +1) into the table. With the default string decoding the batch's
    /// buffers may be disposed after this call returns.
    /// </summary>
    /// <param name="strings">How VARCHAR cells take their bytes; <c>null</c> means
    /// <see cref="StringDecoding.Copy"/>.</param>
    public static void PushArrow(this TableInput input, RecordBatch batch, StringDecoding? strings = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(batch);
        PushArrowCore(input, batch, weights: null, strings ?? DefaultIngestStrings);
    }

    /// <summary>
    /// Push an Arrow batch with explicit per-row weights. <c>weights[i]</c>
    /// is the signed multiplicity of row <c>i</c>: positive for inserts,
    /// negative for retractions, zero to skip. Lets a single batch carry a
    /// mixed-direction Z-set delta (e.g., when replaying a stream). With the default
    /// string decoding the batch's buffers may be disposed after this call.
    /// </summary>
    /// <param name="strings">How VARCHAR cells take their bytes; <c>null</c> means
    /// <see cref="StringDecoding.Copy"/>. <see cref="StringDecoding.Alias"/> makes the engine
    /// keep slices of the batch's buffers: the caller must then not dispose a native-backed
    /// batch while the engine holds rows from it.</param>
    public static void PushArrow(
        this TableInput input, RecordBatch batch, ReadOnlySpan<long> weights, StringDecoding? strings = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(batch);
        ValidateWeights(batch, weights);
        PushArrowCore(input, batch, weights.ToArray(), strings ?? DefaultIngestStrings);
    }

    /// <summary>
    /// <see cref="PushArrow(TableInput, RecordBatch, ReadOnlySpan{long}, StringDecoding?)"/> for a
    /// typed compile's source table: the same decode and the same checks of the input contract.
    /// </summary>
    public static void PushArrow(
        this TypedTableInput input, RecordBatch batch, ReadOnlySpan<long> weights, StringDecoding? strings = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(batch);
        ValidateWeights(batch, weights);
        input.PushDecoded(DecodeCore(
            input.Schema, batch, weights.ToArray(), strings ?? DefaultIngestStrings, input.Name, input.AppendOnly,
            input.Errors.NewFaults()));
    }

    /// <summary>Zero-copy push: <see cref="PushArrow(TableInput, RecordBatch, StringDecoding?)"/>
    /// with <see cref="StringDecoding.Alias"/>.</summary>
    [Obsolete("Use PushArrow(batch, strings: StringDecoding.Alias).")]
    public static void PushArrowZeroCopy(this TableInput input, RecordBatch batch) =>
        input.PushArrow(batch, StringDecoding.Alias);

    /// <summary>Zero-copy push: <see cref="PushArrow(TableInput, RecordBatch, ReadOnlySpan{long}, StringDecoding?)"/>
    /// with <see cref="StringDecoding.Alias"/>.</summary>
    [Obsolete("Use PushArrow(batch, weights, StringDecoding.Alias).")]
    public static void PushArrowZeroCopy(
        this TableInput input, RecordBatch batch, ReadOnlySpan<long> weights) =>
        input.PushArrow(batch, weights, StringDecoding.Alias);

    /// <summary>
    /// Decode an Arrow batch into row-major <c>(values, weight)</c> deltas <b>without
    /// pushing</b> — the expensive per-column Arrow extraction, separated from the
    /// (cheap, engine-serialized) push. A pipelined runner calls this on a reader thread
    /// to decode the next version while the engine processes the current one, then pushes
    /// the result via <see cref="TableInput.Push"/> on the engine thread (two versions
    /// must never merge into one tick). Reads only the table's schema — safe to call
    /// off-thread.
    /// </summary>
    /// <param name="strings">How VARCHAR cells take their bytes; <c>null</c> means
    /// <see cref="StringDecoding.Copy"/>.</param>
    /// <remarks>Under <see cref="IngestErrorPolicy.Quarantine"/> (the input's policy) a bad row is
    /// left out of the result, which carries it (<see cref="DecodedDeltas"/>): pushing the result with
    /// <see cref="TableInput.Push"/> logs it in <c>error_view</c> in the same tick as the good rows.
    /// A batch error, or under reject a row error, throws.</remarks>
    public static DecodedDeltas DecodeArrowDeltas(
        this TableInput input, RecordBatch batch, ReadOnlySpan<long> weights, StringDecoding? strings = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(batch);
        ValidateWeights(batch, weights);
        return DecodeCore(
            input.Schema, batch, weights.ToArray(), strings ?? DefaultIngestStrings, input.Name, input.AppendOnly,
            input.Errors.NewFaults());
    }

    /// <summary><see cref="DecodeArrowDeltas"/> with some rows' weights already found malformed
    /// (<paramref name="faults"/>, their weights 0): a weight column read before the data.</summary>
    internal static DecodedDeltas DecodeArrowDeltas(
        TableInput input, RecordBatch batch, long[] weights, RowFaults? faults, StringDecoding? strings = null) =>
        DecodeCore(input.Schema, batch, weights, strings ?? DefaultIngestStrings, input.Name, input.AppendOnly, faults);

    /// <summary>
    /// A runner's push of one source batch whose weights the connector has read, some found
    /// malformed (<paramref name="weightErrors"/>, their weights 0): under reject the first fails
    /// the batch, under quarantine each is one of the batch's bad rows.
    /// </summary>
    internal static void PushArrow(
        TableInput input, RecordBatch batch, long[] weights, IReadOnlyList<InputContractException>? weightErrors)
    {
        ArgumentNullException.ThrowIfNull(input);
        ValidateWeights(batch, weights);
        CheckShape(batch, input.Schema, input.Name);
        var faults = WeightFaults(input.Errors, weightErrors);
        input.PushDecoded(DecodeCore(input.Schema, batch, weights, DefaultIngestStrings, input.Name, input.AppendOnly, faults));
    }

    /// <summary>The sharded counterpart of <see cref="PushArrow(TableInput, RecordBatch, long[], IReadOnlyList{InputContractException}?)"/>.</summary>
    internal static void PushArrow(
        ShardedTableInput input, RecordBatch batch, long[] weights, IReadOnlyList<InputContractException>? weightErrors)
    {
        ArgumentNullException.ThrowIfNull(input);
        ValidateWeights(batch, weights);
        var schema = input.Schema;
        CheckShape(batch, schema, input.Name);
        var faults = WeightFaults(input.Errors, weightErrors);
        object?[][] Decode(int from, int count)
        {
            var columns = new object?[schema.Count][];
            for (var c = 0; c < columns.Length; c++)
            {
                columns[c] = ExtractChecked(batch, schema, c, from, count, DefaultIngestStrings, input.Name, faults);
            }

            return columns;
        }

        input.PushColumnBlocks(batch.Length, weights, Decode, decoded: true, faults);
    }

    /// <summary>The decode half of <see cref="PushArrow(TableInput, RecordBatch, long[], IReadOnlyList{InputContractException}?)"/>,
    /// for a runner that decodes on one thread and pushes on another: the result carries its bad
    /// rows, which <see cref="TableInput.PushDecoded"/> logs.</summary>
    internal static DecodedDeltas DecodeArrowDeltas(
        TableInput input, RecordBatch batch, long[] weights, IReadOnlyList<InputContractException>? weightErrors)
    {
        ArgumentNullException.ThrowIfNull(input);
        ValidateWeights(batch, weights);
        CheckShape(batch, input.Schema, input.Name);
        return DecodeCore(
            input.Schema, batch, weights, DefaultIngestStrings, input.Name, input.AppendOnly,
            WeightFaults(input.Errors, weightErrors));
    }

    // The collector for a push whose connector found malformed weights: under reject (no collector)
    // the first is thrown, the batch's shape having passed.
    private static RowFaults? WeightFaults(IngestErrorSink errors, IReadOnlyList<InputContractException>? weightErrors)
    {
        var faults = errors.NewFaults();
        foreach (var e in weightErrors ?? [])
        {
            RowFaults.Report(faults, RowFaults.WeightOrder, e);
        }

        return faults;
    }

    private static void ValidateWeights(RecordBatch batch, ReadOnlySpan<long> weights)
    {
        if (weights.Length != batch.Length)
        {
            throw new ArgumentException(
                $"weights length {weights.Length} does not match batch row count {batch.Length}",
                nameof(weights));
        }
    }

    /// <summary>
    /// Sharded counterpart of <see cref="PushArrow(TableInput, RecordBatch, ReadOnlySpan{long})"/>
    /// for a parallel program's source table: the same per-column decode (one column per
    /// thread on a large batch), then <see cref="ShardedTableInput.PushColumns"/>, which
    /// builds the rows and splits them across the replicas by whole-row hash in parallel.
    /// </summary>
    /// <param name="strings">How VARCHAR cells take their bytes; <c>null</c> means
    /// <see cref="StringDecoding.Copy"/>.</param>
    public static void PushArrow(
        this ShardedTableInput input, RecordBatch batch, ReadOnlySpan<long> weights, StringDecoding? strings = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(batch);
        ValidateWeights(batch, weights);
        var schema = input.Schema;
        var decoding = strings ?? DefaultIngestStrings;
        CheckShape(batch, schema, input.Name);

        // Decoded in row blocks inside the parallel row build, not as whole-batch boxed columns:
        // a whole column is an object?[rowCount] on the large-object heap (design-chunked-deltas §8).
        var faults = input.Errors.NewFaults();
        object?[][] Decode(int from, int count)
        {
            var columns = new object?[schema.Count][];
            for (var c = 0; c < columns.Length; c++)
            {
                columns[c] = ExtractChecked(batch, schema, c, from, count, decoding, input.Name, faults);
            }

            return columns;
        }

        // The decoder has checked every cell (ExtractChecked); the build checks NULLs and weights,
        // skips the bad rows, and logs them once, whichever thread decoded them.
        input.PushColumnBlocks(batch.Length, weights.ToArray(), Decode, decoded: true, faults);
    }

    private static void PushArrowCore(
        TableInput input, RecordBatch batch, long[]? weights, StringDecoding strings) =>
        input.PushDecoded(DecodeCore(
            input.Schema, batch, weights, strings, input.Name, input.AppendOnly, input.Errors.NewFaults()));

    /// <summary>
    /// The batch errors (docs/design-data-errors.md): the batch's arity, and each column's Arrow type
    /// against the declared one (<see cref="ArrowColumns.ShapeError"/>). Checked on the whole batch
    /// before any row is decoded, so a batch with both kinds of error reports the batch error.
    /// </summary>
    internal static void CheckShape(RecordBatch batch, SqlSchema schema, string table)
    {
        if (batch.ColumnCount != schema.Count)
        {
            // Schema drift, as a column of the wrong type is: a batch error, so a runner fails the
            // drain without poisoning.
            throw IngestErrors.Batch(
                IngestErrorCode.ColumnCount,
                $"the Arrow batch has {batch.ColumnCount} columns; the table has {schema.Count}",
                table, column: null);
        }

        for (var c = 0; c < schema.Count; c++)
        {
            if (ArrowColumns.ShapeError(batch.Column(c), schema[c].Type) is { } e)
            {
                throw IngestErrors.Batch(e.Code, e.Message, table, schema[c].Name);
            }
        }
    }

    /// <summary>
    /// <see cref="ArrowColumns.Extract(IArrowArray, SqlType, int, int, StringDecoding)"/> for one
    /// column of a block, then the row checks of the input contract on it
    /// (<see cref="ArrowColumns.CheckIngest"/>: invalid UTF-8, a DECIMAL past its precision, a date,
    /// time or timestamp out of range), each an <see cref="InputContractException"/> naming the table,
    /// column and row (docs/input-contract.md). The column's type was checked by
    /// <see cref="CheckShape"/>.
    /// </summary>
    private static object?[] ExtractChecked(
        RecordBatch batch, SqlSchema schema, int column, int from, int count, StringDecoding strings, string table,
        RowFaults? faults)
    {
        var array = batch.Column(column);
        var type = schema[column].Type;
        var cells = ArrowColumns.Extract(array, type, from, count, strings);
        ArrowColumns.CheckIngest(array, type, from, count, cells, table, schema[column].Name, faults, column);
        return cells;
    }

    /// <summary>
    /// Decodes <paramref name="batch"/> into deltas, dropping zero-weight rows. Every check of the input
    /// contract runs here: the batch's shape first (<see cref="CheckShape"/>), then each block's cells
    /// (<see cref="ExtractChecked"/>), NULLs and weights, before the drop, so they cover every row of
    /// the batch, as the sharded path's do, and report its position in the batch. The rows are pushed
    /// with <see cref="TableInput.PushDecoded"/>, which checks nothing again.
    /// </summary>
    private static DecodedDeltas DecodeCore(
        SqlSchema schema, RecordBatch batch, long[]? weights, StringDecoding strings, string table, bool appendOnly,
        RowFaults? faults)
    {
        var columnCount = schema.Count;
        CheckShape(batch, schema, table);

        var rowCount = batch.Length;

        var deltas = new DecodedDeltas(rowCount);
        var hasWeights = weights is not null;
        var perColumn = new object?[columnCount][];
        var notNull = Enumerable.Range(0, columnCount).Where(c => !schema[c].Type.Nullable).ToArray();

        // Per block of rows: each column walks its Arrow array in one typed loop (no per-cell
        // virtual dispatch), then the block's rows are assembled row-major. Blocks keep the boxed
        // column buffers off the large-object heap (docs/design-chunked-deltas.md §8).
        const int BlockRows = 4096;
        for (var block = 0; block < rowCount; block += BlockRows)
        {
            var count = Math.Min(BlockRows, rowCount - block);
            for (var c = 0; c < columnCount; c++)
            {
                perColumn[c] = ExtractChecked(batch, schema, c, block, count, strings, table, faults);
            }

            for (var r = 0; r < count; r++)
            {
                var i = block + r;
                var weight = hasWeights ? weights![i] : 1L;
                if (weight < 0 && appendOnly)
                {
                    RowFaults.Report(faults, RowFaults.WeightOrder, IngestErrors.Row(
                        IngestErrorCode.AppendOnlyDelete,
                        "a delete (negative weight) was pushed to a table declared append_only", table, column: null, i));
                }

                foreach (var c in notNull)
                {
                    if (perColumn[c][r] is null)
                    {
                        RowFaults.Report(faults, c, IngestErrors.Row(
                            IngestErrorCode.NullInNotNull, "NULL pushed to a NOT NULL column", table, schema[c].Name, i));
                        break;
                    }
                }

                // A bad row (any check above, a cell, or a malformed weight found before the decode)
                // is skipped, its cells kept for its error row.
                var bad = faults is not null && faults.IsBad(i);
                if (weight == 0 && !bad)
                {
                    continue;
                }

                var row = new object?[columnCount];
                for (var c = 0; c < columnCount; c++)
                {
                    row[c] = perColumn[c][r];
                }

                if (bad)
                {
                    faults!.Attach(i, row, weight);
                    continue;
                }

                deltas.Add((row, weight));
            }
        }

        // The bad rows ride with the rows to their push, which logs them; a clean decode's collector
        // goes back for the next.
        deltas.Faults = faults is { Any: true } ? faults : null;
        if (deltas.Faults is null)
        {
            faults?.Release();
        }
        return deltas;
    }
}

/// <summary>
/// A delta produced by <see cref="ArrowExtensions.ToArrowDelta"/>: an Arrow
/// <see cref="Apache.Arrow.RecordBatch"/> of rows alongside the matching
/// Z-set weights. <c>Weights.Length == Rows.Length</c>; positive weights are
/// inserts, negative are retractions.
/// </summary>
public sealed record ArrowDelta(RecordBatch Rows, long[] Weights);

/// <summary>A view's net change for an incremental sink (see <see cref="ArrowExtensions.ToArrowChanges"/>).</summary>
public sealed record ArrowChanges(
    RecordBatch Inserts,
    IReadOnlyList<object> InsertKeys,
    IReadOnlyList<(object Key, long Count)> Deletes);
