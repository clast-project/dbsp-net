// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using DbspNet.Sql.Compiler;
using ArrowSchema = Apache.Arrow.Schema;

namespace DbspNet.Arrow;

/// <summary>
/// Apache Arrow IPC streaming for <see cref="CompiledQuery"/> output and
/// <see cref="TableInput"/> ingest. Z-set weights are encoded inline as a
/// trailing <c>__weight</c> Int64 column on the streamed schema, so a
/// recipient that doesn't know about weights still sees a well-formed
/// Arrow stream (with one extra column it can ignore).
/// </summary>
/// <remarks>
/// <para><b>Wire format.</b> A standard Arrow IPC stream: one schema header
/// followed by one or more record batches. The schema is the table /
/// query schema with one extra <c>__weight : Int64 (not null)</c> field at
/// the end. A reader that doesn't expect weights can read everything
/// except the trailing column as the data; a reader that does (this one)
/// strips it and applies signed multiplicities.</para>
/// <para>For one-shot snapshots use <see cref="ArrowIpcExtensions.WriteArrowStream"/>;
/// for multi-batch streaming (e.g. one batch per Step) keep an
/// <see cref="ArrowDeltaWriter"/> open across calls.</para>
/// </remarks>
public static class ArrowIpcExtensions
{
    internal const string WeightFieldName = "__weight";

    /// <summary>
    /// Write the query's current output Z-set delta as a single-batch
    /// Arrow IPC stream. The destination is closed when this method
    /// returns unless <paramref name="leaveOpen"/> is true.
    /// </summary>
    public static void WriteArrowStream(
        this CompiledQuery query, Stream destination, bool leaveOpen = false)
    {
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(destination);
        using var writer = query.OpenArrowDeltaWriter(destination, leaveOpen);
        writer.WriteDelta(query.ToArrowDelta());
    }

    /// <summary>
    /// Open a multi-batch IPC writer bound to the query's output schema.
    /// Each <see cref="ArrowDeltaWriter.WriteDelta"/> call appends one
    /// batch; <see cref="IDisposable.Dispose"/> writes the IPC stream
    /// terminator. Use when streaming a sequence of deltas (one per
    /// <c>Step()</c>) to the same destination.
    /// </summary>
    public static ArrowDeltaWriter OpenArrowDeltaWriter(
        this CompiledQuery query, Stream destination, bool leaveOpen = false)
    {
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(destination);
        var dataSchema = ArrowSchemaBridge.ToArrow(query.OutputSchema);
        var schemaWithWeight = AppendWeightField(dataSchema);
        return new ArrowDeltaWriter(destination, schemaWithWeight, leaveOpen);
    }

    /// <summary>
    /// Read every batch from an Arrow IPC stream and push each into the
    /// table. If a batch's trailing column is named <c>__weight</c> and is
    /// Int64, it is consumed as signed Z-set multiplicities; otherwise
    /// every row is pushed at weight +1. Only a <c>__weight</c> one column beyond
    /// the table's columns is a weight column, and one that is not Int64 is
    /// rejected; at the table's own arity it is data. Returns the total row count
    /// across all batches (sum of <c>RecordBatch.Length</c>, before weight
    /// expansion).
    /// </summary>
    /// <remarks>
    /// Does not call <c>Step()</c> between batches — caller controls
    /// commit timing. To process each batch as its own tick, use
    /// <see cref="ReadArrowStreamBatches"/> instead.
    /// <para>The stream is one push: every batch is decoded, checked and encoded before any row is
    /// pushed, so a stream with a rejected batch (an <see cref="DbspNet.Sql.Compiler.InputContractException"/>)
    /// changes nothing, as a rejected <see cref="TableInput.Push"/> doesn't. Each batch is encoded as it
    /// is read, so only one batch is ever held as boxed rows; the encoded rows own their bytes, so each
    /// batch is disposed once encoded.</para>
    /// </remarks>
    public static int ReadArrowStream(
        this TableInput input, Stream source, bool leaveOpen = false)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(source);
        using var reader = new ArrowStreamReader(source, leaveOpen);
        var total = 0;

        // Each batch encoded as it is read (only one batch is ever held as boxed rows), and pushed
        // only once the whole stream has passed: the same peak as pushing batch by batch, since the
        // pushes stay queued until the next step anyway.
        var encoded = new List<DbspNet.Core.Collections.ZSet<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64>>();

        // Under quarantine, the stream's bad rows, at their positions in the stream: logged once the
        // whole stream has passed, with its good rows (a batch error still rejects the whole stream).
        DbspNet.Sql.Compiler.RowFaults? faults = null;
        long firstRow = 0;
        while (reader.ReadNextRecordBatch() is { } batch)
        {
            using (batch)
            {
                try
                {
                    var decoded = DecodeBatch(input, batch);
                    encoded.Add(input.EncodeDecoded(decoded));
                    if (decoded.Faults is { } batchFaults)
                    {
                        (faults ??= new DbspNet.Sql.Compiler.RowFaults()).AddAll(batchFaults, firstRow);
                    }
                }
                catch (DbspNet.Sql.Compiler.InputContractException e) when (e.Row is { } row && firstRow > 0)
                {
                    // Name the row's position in the stream, not in its batch.
                    throw e.AtRow(firstRow + row);
                }

                total += batch.Length;
                firstRow += batch.Length;
            }
        }

        foreach (var zset in encoded)
        {
            input.PushEncoded(zset);
        }

        input.LogFaults(faults);
        return total;
    }

    /// <summary>
    /// Read batches lazily — yields the row count of each batch after
    /// pushing it, so callers can <c>Step()</c> between batches and react
    /// to per-tick output. The reader and the source stream are disposed
    /// when enumeration completes.
    /// </summary>
    public static IEnumerable<int> ReadArrowStreamBatches(
        this TableInput input, Stream source, bool leaveOpen = false)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(source);
        using var reader = new ArrowStreamReader(source, leaveOpen);
        while (reader.ReadNextRecordBatch() is { } batch)
        {
            using (batch)
            {
                IngestBatch(input, batch);
                yield return batch.Length;
            }
        }
    }

    private static void IngestBatch(TableInput input, RecordBatch batch) => input.PushDecoded(DecodeBatch(input, batch));

    // One IPC batch decoded and checked (its weight column split off), not yet pushed; under
    // quarantine it carries its bad rows.
    private static DbspNet.Sql.Compiler.DecodedDeltas DecodeBatch(TableInput input, RecordBatch batch)
    {
        if (TryStripWeightColumn(batch, input.Schema.Count, input.Name, out var rowsBatch, out var weightArray))
        {
            using (rowsBatch)
            {
                // Batch errors first (docs/design-data-errors.md): the data columns' shapes before
                // any weight value, so a wrong Arrow type is not reported as a NULL weight.
                ArrowExtensions.CheckShape(rowsBatch, input.Schema, input.Name);
                var faults = input.Errors.NewFaults();
                return ArrowExtensions.DecodeArrowDeltas(
                    input, rowsBatch, ReadWeights(weightArray, input.Name, faults), faults);
            }
        }

        var ones = new long[batch.Length];
        System.Array.Fill(ones, 1L);
        return input.DecodeArrowDeltas(batch, ones);
    }

    /// <summary>
    /// Splits off the weight column: a trailing <c>__weight</c> exactly one column beyond the
    /// table's arity, which must be Int64 (docs/input-contract.md row H; another type is rejected
    /// rather than ingested as data at weight +1). At the table's own arity a <c>__weight</c>
    /// column is the table's last data column, whatever its type. Only the column's type is checked
    /// here (a batch error); its values are read by <see cref="ReadWeights"/>.
    /// </summary>
    private static bool TryStripWeightColumn(
        RecordBatch batch, int tableArity, string table, out RecordBatch rowsBatch, out Int64Array weightArray)
    {
        var schema = batch.Schema;
        var lastIdx = schema.FieldsList.Count - 1;
        if (lastIdx != tableArity || schema.FieldsList[lastIdx].Name != WeightFieldName)
        {
            rowsBatch = null!;
            weightArray = null!;
            return false;
        }

        if (schema.FieldsList[lastIdx].DataType is not Int64Type)
        {
            throw DbspNet.Sql.Compiler.IngestErrors.Batch(
                DbspNet.Sql.Compiler.IngestErrorCode.WeightColumnType,
                $"the {WeightFieldName} column of an Arrow IPC batch is {schema.FieldsList[lastIdx].DataType.Name}, not Int64",
                table, WeightFieldName);
        }

        var dataFields = new Field[lastIdx];
        for (var i = 0; i < lastIdx; i++)
        {
            dataFields[i] = schema.FieldsList[i];
        }

        var dataSchema = new ArrowSchema(dataFields, schema.Metadata);
        var dataArrays = new IArrowArray[lastIdx];
        for (var i = 0; i < lastIdx; i++)
        {
            dataArrays[i] = batch.Column(i);
        }

        rowsBatch = new RecordBatch(dataSchema, dataArrays, batch.Length);
        weightArray = (Int64Array)batch.Column(lastIdx);
        return true;
    }

    /// <summary>The weight column's values: a NULL weight is a row error, thrown under reject
    /// (<paramref name="faults"/> null), else recorded with the row's weight left 0.</summary>
    private static long[] ReadWeights(Int64Array weightArray, string table, DbspNet.Sql.Compiler.RowFaults? faults)
    {
        var weights = new long[weightArray.Length];
        var values = weightArray.Values;
        for (var i = 0; i < weights.Length; i++)
        {
            // A NULL weight read its backing slot, usually 0, which dropped the row silently
            // (docs/input-contract.md row H).
            if (weightArray.IsNull(i))
            {
                DbspNet.Sql.Compiler.RowFaults.Report(faults, DbspNet.Sql.Compiler.RowFaults.WeightOrder, DbspNet.Sql.Compiler.IngestErrors.Row(
                    DbspNet.Sql.Compiler.IngestErrorCode.MalformedWeight,
                    "NULL weight in an Arrow IPC batch", table, WeightFieldName, i));
                continue;
            }

            weights[i] = values[i];
        }

        return weights;
    }

    internal static ArrowSchema AppendWeightField(ArrowSchema dataSchema)
    {
        var fields = new Field[dataSchema.FieldsList.Count + 1];
        for (var i = 0; i < dataSchema.FieldsList.Count; i++)
        {
            fields[i] = dataSchema.FieldsList[i];
        }

        fields[^1] = new Field(WeightFieldName, Int64Type.Default, nullable: false);
        return new ArrowSchema(fields, dataSchema.Metadata);
    }
}

/// <summary>
/// Multi-batch IPC writer. One instance is bound to a destination stream
/// and a fixed schema (data columns + trailing <c>__weight</c>); each
/// call to <see cref="WriteDelta"/> appends a record batch. Disposing
/// writes the IPC stream terminator.
/// </summary>
public sealed class ArrowDeltaWriter : IDisposable
{
    private readonly ArrowStreamWriter _writer;
    private readonly Stream _stream;
    private readonly bool _leaveOpen;
    private readonly ArrowSchema _schemaWithWeight;
    private bool _disposed;

    internal ArrowDeltaWriter(Stream destination, ArrowSchema schemaWithWeight, bool leaveOpen)
    {
        _stream = destination;
        _leaveOpen = leaveOpen;
        _schemaWithWeight = schemaWithWeight;
        _writer = new ArrowStreamWriter(destination, schemaWithWeight, leaveOpen: true);
    }

    /// <summary>
    /// Append <paramref name="delta"/> as one record batch. The delta's
    /// <c>Rows.Schema</c> must match the data columns this writer was
    /// opened with (i.e. the producing query's output schema).
    /// </summary>
    public void WriteDelta(ArrowDelta delta)
    {
        ArgumentNullException.ThrowIfNull(delta);
        ObjectDisposedException.ThrowIf(_disposed, this);

        // Build the per-batch weight column, then concat the data arrays.
        var n = delta.Rows.Length;
        var weightBuilder = new Int64Array.Builder().Reserve(n);
        for (var i = 0; i < n; i++)
        {
            weightBuilder.Append(delta.Weights[i]);
        }

        var dataArrayCount = delta.Rows.ColumnCount;
        var arrays = new IArrowArray[dataArrayCount + 1];
        for (var i = 0; i < dataArrayCount; i++)
        {
            arrays[i] = delta.Rows.Column(i);
        }

        arrays[dataArrayCount] = weightBuilder.Build();

        using var batch = new RecordBatch(_schemaWithWeight, arrays, n);
        _writer.WriteRecordBatch(batch);
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _writer.WriteEnd();
        _writer.Dispose();
        if (!_leaveOpen)
        {
            _stream.Dispose();
        }

        _disposed = true;
    }
}
