// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// The fully-compiled output of a SQL query: a <see cref="RootCircuit"/>
/// with typed handles for each source table (push <c>INSERT</c>/<c>DELETE</c>
/// deltas via <see cref="TableInput"/>) and one output handle exposing the
/// result view as a <see cref="ZSet{StructuralRow, Z64}"/>.
/// </summary>
public sealed class CompiledQuery : ICompiledCircuit
{
    private readonly IntegratedViewHandle<StructuralRow>? _view;

    internal CompiledQuery(
        RootCircuit circuit,
        IReadOnlyDictionary<string, TableInput> inputs,
        OutputHandle<ZSet<StructuralRow, Z64>> output,
        Schema outputSchema,
        IntegratedViewHandle<StructuralRow>? view = null)
    {
        Circuit = circuit;
        Inputs = inputs;
        Output = output;
        OutputSchema = outputSchema;
        _view = view;
    }

    public RootCircuit Circuit { get; }

    public IReadOnlyDictionary<string, TableInput> Inputs { get; }

    public OutputHandle<ZSet<StructuralRow, Z64>> Output { get; }

    public Schema OutputSchema { get; }

    /// <summary>
    /// True when the query was compiled with <see cref="CompileOptions.StoredOutput"/>,
    /// so <see cref="CurrentView"/> / <see cref="EnumerateView"/> are available.
    /// </summary>
    public bool HasStoredOutput => _view is not null;

    /// <summary>The stored view's handle (null without <see cref="CompileOptions.StoredOutput"/>): a full write streams
    /// from its blocks or rows (docs/design-memory-limits.md §7.8).</summary>
    internal IntegratedViewHandle<StructuralRow>? View => _view;

    /// <summary>
    /// Convenience: push the queued deltas on every input, then commit one tick.
    /// </summary>
    public void Step()
    {
        Circuit.Step();
        ErrorSink?.PublishLate();
    }

    /// <summary>
    /// Convenience: advance the logical clock (<c>NOW()</c> for temporal filters)
    /// to <paramref name="microsSinceEpoch"/> before the next <see cref="Step"/>.
    /// Monotone non-decreasing; see <see cref="RootCircuit.AdvanceTime"/>.
    /// </summary>
    public void AdvanceClock(long microsSinceEpoch) => Circuit.AdvanceTime(microsSinceEpoch);

    public TableInput Table(string name) => Inputs[name];

    /// <summary>
    /// Convenience: snapshot per-operator runtime metrics (state size, last-tick
    /// output size, GC frontier and cumulative GC drops). See
    /// <see cref="RootCircuit.CollectStats"/>.
    /// </summary>
    public IReadOnlyList<DbspNet.Core.Circuit.OperatorStat> CollectStats() => Circuit.CollectStats();

    /// <summary>The current output <b>delta</b> Z-set (only meaningful after
    /// <see cref="Step"/>).</summary>
    public ZSet<StructuralRow, Z64> Current => Output.Current;

    /// <summary>
    /// The <c>error_view</c> rows of the last tick (<see cref="ErrorView.Schema"/>): each ingest row
    /// error quarantined by a push before the step, and each row a LATENESS column dropped, at +1
    /// (docs/design-data-errors.md). A program has the same rows as its table <c>error_view</c>.
    /// </summary>
    public ZSet<StructuralRow, Z64> Errors => ErrorRows?.Current ?? ZSet<StructuralRow, Z64>.Empty;

    internal QueryErrorRows? ErrorRows { get; init; }

    /// <summary>The query's ingest errors: its policy and counters.</summary>
    internal IngestErrorSink? ErrorSink { get; init; }

    /// <summary>Each source table's ingest errors and late rows so far.</summary>
    public IReadOnlyList<IngestErrorStat> IngestErrorStats() => ErrorSink?.Stats() ?? [];

    /// <summary>
    /// The full current <b>view</b> contents — every output delta integrated so far
    /// — for a truncate-mode sink to write as a full snapshot per batch. Requires
    /// the query to have been compiled with <see cref="CompileOptions.StoredOutput"/>
    /// (see <see cref="HasStoredOutput"/>); throws otherwise. Valid until the next
    /// <see cref="Step"/> (the same lifetime as <see cref="Current"/>).
    /// </summary>
    public ZSet<StructuralRow, Z64> CurrentView =>
        (_view ?? throw new InvalidOperationException(
            "CurrentView requires CompileOptions.StoredOutput; this query emits deltas only.")).Current;

    /// <summary>
    /// Enumerate the full current view as <c>(row values, weight)</c> pairs in the
    /// internal storage representation (VARCHAR as <see cref="Utf8String"/>, DECIMAL
    /// as <c>Decimal128</c>) — a convenience seam for an output adapter, which maps
    /// these to its wire format (e.g. Arrow for a Delta sink). See
    /// <see cref="CurrentView"/> for the requirements.
    /// </summary>
    public IEnumerable<(object?[] Values, long Weight)> EnumerateView()
    {
        foreach (var (row, weight) in CurrentView)
        {
            var values = new object?[OutputSchema.Count];
            for (var i = 0; i < values.Length; i++)
            {
                values[i] = row[i];
            }

            yield return (values, weight.Value);
        }
    }

    /// <summary>
    /// Look up the weight of a specific row in the current output. Hides
    /// the internal storage representation: callers pass <see cref="string"/>
    /// values for VARCHAR columns and they are encoded to
    /// <see cref="Utf8String"/> against the output schema. Other types pass
    /// through unchanged.
    /// </summary>
    public Z64 WeightOf(params object?[] values)
    {
        var encoded = BoundaryEncoder.Encode(OutputSchema, values);
        return Current.WeightOf(new StructuralRow(encoded));
    }
}

/// <summary>
/// Boundary string-encoder shared by <see cref="TableInput"/> (input side)
/// and <see cref="CompiledQuery.WeightOf"/> (observation side). Lets callers
/// stay in .NET <see cref="string"/> idioms without knowing the internal
/// storage shape:
/// <list type="bullet">
///   <item>VARCHAR columns: <c>string</c> → <see cref="Utf8String"/></item>
///   <item>DECIMAL columns: <c>string</c> → <see cref="Clast.DatabaseDecimal.Values.Decimal128"/>
///         using the column's declared precision and scale</item>
/// </list>
/// Other types pass through unchanged.
/// </summary>
internal static class BoundaryEncoder
{
    public static object?[] Encode(Schema schema, object?[] values)
    {
        object?[]? encoded = null;
        for (var i = 0; i < values.Length; i++)
        {
            if (values[i] is not string s)
            {
                continue;
            }

            switch (schema[i].Type)
            {
                case SqlVarcharType:
                    encoded ??= (object?[])values.Clone();
                    encoded[i] = Utf8String.Of(s);
                    break;
                case SqlDecimalType d:
                    encoded ??= (object?[])values.Clone();
                    encoded[i] = Clast.DatabaseDecimal.Text.DecimalText.ParseDecimal128(
                        s, Clast.DatabaseDecimal.DecimalType.Numeric(d.Precision, d.Scale));
                    break;
            }
        }

        return encoded ?? values;
    }
}

/// <summary>
/// Ergonomic input handle for a source table in a <see cref="CompiledQuery"/>.
/// Buffers <c>INSERT</c> / <c>DELETE</c> deltas and pushes them to the
/// circuit as a single <see cref="ZSet{StructuralRow, Z64}"/> on every call
/// — so each public method corresponds to one <see cref="InputHandle{T}.Push"/>.
/// </summary>
public sealed class TableInput
{
    private readonly InputHandle<ZSet<StructuralRow, Z64>> _handle;
    private readonly IRowCodec<StructuralRow> _codec;

    private readonly InputContract _contract;

    internal TableInput(
        InputHandle<ZSet<StructuralRow, Z64>> handle,
        Schema schema,
        IRowCodec<StructuralRow> codec,
        string name = "",
        bool appendOnly = false,
        IngestErrorSink? errors = null)
    {
        _handle = handle;
        _codec = codec;
        Schema = schema;
        _contract = new InputContract(name, schema, appendOnly);
        Errors = errors ?? new IngestErrorSink(IngestErrorPolicyMode.Current);
    }

    /// <summary>Where this table's quarantined rows go, and the policy that decides whether they are
    /// quarantined (shared by every table of the circuit).</summary>
    internal IngestErrorSink Errors { get; }

    /// <summary>The source a runner is pushing from, for the metadata of the error rows a push
    /// logs; null for a push made directly.</summary>
    internal IngestSource? Source { get; set; }

    public Schema Schema { get; }

    /// <summary>The table's name, as the errors of the input contract report it.</summary>
    public string Name => _contract.Table;

    /// <summary>Whether the table is declared <c>append_only</c>: a negative weight is then
    /// rejected (docs/input-contract.md).</summary>
    public bool AppendOnly => _contract.AppendOnly;

    /// <summary>
    /// Fires after every <see cref="Push"/> / <see cref="Insert"/> /
    /// <see cref="Delete"/> with the resulting Z-set delta. Used by the
    /// persistence layer (<c>DbspNet.Persistence.WalRecorder</c>) to
    /// capture per-tick inputs for the WAL. Internal — consumers use
    /// <c>WalRecorder</c>, not this event directly.
    /// </summary>
    internal event Action<ZSet<StructuralRow, Z64>>? OnPushed;

    /// <summary>
    /// Fires when <see cref="DiscardQueued"/> drops every push since the last step, so an observer
    /// of <see cref="OnPushed"/> (the WAL's per-tick buffer) drops them too: a discarded batch never
    /// reached the circuit and must not be recorded or replayed.
    /// </summary>
    internal event Action? OnDiscarded;

    public void Insert(params object?[] values) => PushSingle(values, weight: 1);

    public void Delete(params object?[] values) => PushSingle(values, weight: -1);

    public void Push(IEnumerable<(object?[] Values, long Weight)> deltas)
    {
        ArgumentNullException.ThrowIfNull(deltas);
        var b = deltas.TryGetNonEnumeratedCount(out var n)
            ? new ZSetBuilder<StructuralRow, Z64>(n)
            : new ZSetBuilder<StructuralRow, Z64>();
        // The whole push is checked before any of it reaches the circuit: a rejected push
        // changes no state (docs/input-contract.md). Under quarantine a bad row is skipped and
        // logged in error_view instead (docs/design-data-errors.md).
        var faults = Errors.NewFaults();
        long row = 0;
        foreach (var (vs, w) in deltas)
        {
            ValidateArity(vs);
            if (!_contract.Check(vs, w, row, faults))
            {
                faults!.Attach(row++, vs, w);
                continue;
            }

            row++;
            b.Add(_codec.BuildRow(Schema, BoundaryEncoder.Encode(Schema, vs)), new Z64(w));
        }

        var zset = b.Build();
        OnPushed?.Invoke(zset);
        _handle.Push(zset);
        LogFaults(faults);

        // Rows a decoder checked (DecodeArrowDeltas) carry the bad rows it skipped.
        if (deltas is DecodedDeltas { Faults: { } decoded })
        {
            LogFaults(decoded);
        }
    }

    /// <summary>Log the bad rows of a push in error_view (nothing when there are none).</summary>
    internal void LogFaults(RowFaults? faults)
    {
        if (faults is { Any: true })
        {
            Errors.Log(Name, Schema, faults, Source);
        }

        faults?.Release();
    }

    /// <summary>
    /// <see cref="Push"/> for rows the Arrow decoder has already checked against the whole input
    /// contract (types, values, NULLs and weights, at their positions in the batch): only the arity
    /// is checked here, so a decoded row's VARCHAR is not validated as UTF-8 twice.
    /// </summary>
    internal void PushDecoded(List<(object?[] Values, long Weight)> deltas)
    {
        PushEncoded(EncodeDecoded(deltas));
        if (deltas is DecodedDeltas { Faults: { } faults })
        {
            LogFaults(faults);
        }
    }

    /// <summary>
    /// The first half of <see cref="PushDecoded"/>: checked rows encoded into the Z-set a push would
    /// queue, without pushing it. <c>ReadArrowStream</c> encodes each batch as it reads it and pushes
    /// them all once the whole stream has passed, so it holds the stream encoded, not as boxed rows.
    /// </summary>
    internal ZSet<StructuralRow, Z64> EncodeDecoded(List<(object?[] Values, long Weight)> deltas)
    {
        var b = new ZSetBuilder<StructuralRow, Z64>(deltas.Count);
        foreach (var (vs, w) in deltas)
        {
            ValidateArity(vs);
            b.Add(_codec.BuildRow(Schema, BoundaryEncoder.Encode(Schema, vs)), new Z64(w));
        }

        return b.Build();
    }

    /// <summary>The second half of <see cref="PushDecoded"/>: queue an encoded delta.</summary>
    internal void PushEncoded(ZSet<StructuralRow, Z64> zset)
    {
        OnPushed?.Invoke(zset);
        _handle.Push(zset);
    }

    /// <summary>Drop every push queued since the last step (<see cref="InputHandle{T}.Discard"/>):
    /// a runner that rejects a version after pushing its first batches leaves no state changed.</summary>
    internal void DiscardQueued()
    {
        _handle.Discard();
        OnDiscarded?.Invoke();

        // The version's error rows were queued with it (a runner ticks one source at a time).
        Errors.Discard?.Invoke();
    }

    private void PushSingle(object?[] values, long weight)
    {
        ValidateArity(values);
        var faults = Errors.NewFaults();
        if (!_contract.Check(values, weight, row: 0, faults))
        {
            faults!.Attach(0, values, weight);
            LogFaults(faults);
            return;
        }

        faults?.Release();

        var z = ZSet.Singleton(
            _codec.BuildRow(Schema, BoundaryEncoder.Encode(Schema, values)),
            new Z64(weight));
        OnPushed?.Invoke(z);
        _handle.Push(z);
    }

    private void ValidateArity(object?[] values)
    {
        if (values.Length != Schema.Count)
        {
            throw new ArgumentException(
                $"row arity {values.Length} does not match schema arity {Schema.Count}",
                nameof(values));
        }
    }
}
