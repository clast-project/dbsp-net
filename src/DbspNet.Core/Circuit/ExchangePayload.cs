// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit.Operators;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Core.Circuit;

/// <summary>What the compiler says of a stream's rows, for an exchange that turns them into bytes: their format, or why
/// they have none.</summary>
internal sealed record ExchangeRows(IExchangeRowFormat? Format, string? Refusal = null);

/// <summary>A <see cref="Stream{T}"/>'s formats, whatever it carries.</summary>
internal interface IFormattedStream
{
    /// <summary><see cref="Stream{T}.RowFormat"/>.</summary>
    ExchangeRows? RowFormat { get; }

    /// <summary><see cref="Stream{T}.DeltaFormat"/>.</summary>
    object? DeltaFormat { get; }
}

/// <summary>Why an exchange has no codec.</summary>
internal enum ExchangeRefusal
{
    /// <summary>The compiler gave its rows' schema, but not a format: a column has no block encoding, or the rows were given
    /// two layouts.</summary>
    Rows,

    /// <summary>Its rows are not structural ones (a typed plan's).</summary>
    RowType,

    /// <summary>Nobody gave its rows a schema.</summary>
    NoFormat,
}

/// <summary>
/// What one exchange sends, as the code that opens it knows it (docs/design-distributed.md, D3): the kind of batch, and the
/// streams whose formats describe its rows. The compiler attaches some formats after the exchange is opened, so they
/// are read at the end of the build (<see cref="CodecSource{TBatch}"/>).
/// </summary>
internal sealed class ExchangePayload
{
    private enum Batch
    {
        Bucket,
        Pair,
        WeightedRows,
        Rows,
        None,
    }

    private readonly Batch _batch;
    private readonly IFormattedStream[] _rows;
    private readonly Delegate? _keyOf;
    private readonly IFormattedStream? _grouped;

    private ExchangePayload(Batch batch, IFormattedStream[] rows, Delegate? keyOf = null, IFormattedStream? grouped = null) =>
        (_batch, _rows, _keyOf, _grouped) = (batch, rows, keyOf, grouped);

    /// <summary>Completions only.</summary>
    public static ExchangePayload Nothing { get; } = new(Batch.None, []);

    /// <summary>Buckets of <paramref name="rows"/>' rows.</summary>
    /// <param name="keyOf">For an exchange that indexes: a grouped bucket's key.</param>
    /// <param name="grouped">For an exchange that indexes: the stream whose delta format a spilled grouped bucket is in.</param>
    public static ExchangePayload Bucket(IFormattedStream rows, Delegate? keyOf = null, IFormattedStream? grouped = null) =>
        new(Batch.Bucket, [rows], keyOf, grouped);

    /// <summary>A bucket of each side's rows, never grouped.</summary>
    public static ExchangePayload Pair(IFormattedStream left, IFormattedStream right) => new(Batch.Pair, [left, right]);

    /// <summary>Lists of rows with weights.</summary>
    public static ExchangePayload WeightedRows(IFormattedStream rows) => new(Batch.WeightedRows, [rows]);

    /// <summary>Lists of rows.</summary>
    public static ExchangePayload Rows(IFormattedStream rows) => new(Batch.Rows, [rows]);

    /// <summary>What two groups must agree on: the kind of batch, and each side's rows. Read once the replica is built.</summary>
    public string Describe()
    {
        var text = _batch.ToString();
        foreach (var rows in _rows)
        {
            text += " of " + (rows.RowFormat?.Format?.Description ?? "unknown rows");
        }

        return _keyOf is null ? text : $"{text}, grouped spill {(_grouped?.DeltaFormat as ITraceBlockFormat)?.Id ?? "none"}";
    }

    /// <summary>A codec for one port, or null and why there is none.</summary>
    /// <param name="exchange">What errors call the exchange.</param>
    /// <param name="parts"><see cref="ExchangePort{TBatch}.HeldBuckets"/>.</param>
    public BatchCodec<TBatch>? TryCreate<TBatch>(string exchange, int parts, out ExchangeRefusal reason, out string? why)
    {
        reason = ExchangeRefusal.RowType;
        why = null;
        if (_batch == Batch.None)
        {
            return new NoBatchCodec<TBatch>(exchange);
        }

        var structural = _batch switch
        {
            Batch.Bucket => typeof(IReadOnlyList<KeyValuePair<StructuralRow, Z64>>),
            Batch.Pair => typeof(ExchangeIndexJoinOp<StructuralRow, StructuralRow, StructuralRow, Z64>.DualBucket),
            Batch.WeightedRows => typeof(List<KeyValuePair<StructuralRow, Z64>>),
            _ => typeof(List<StructuralRow>),
        };
        if (typeof(TBatch) != structural || _keyOf is not (null or Func<StructuralRow, StructuralRow>))
        {
            why = "its rows are not structural rows (a typed plan has no row encoding)";
            return null;
        }

        var formats = new IExchangeRowFormat[_rows.Length];
        for (var i = 0; i < formats.Length; i++)
        {
            var side = _batch != Batch.Pair ? "" : i == 0 ? "left side: " : "right side: ";
            if (_rows[i].RowFormat is not { } rows)
            {
                reason = ExchangeRefusal.NoFormat;
                why = side + "its rows were given no schema";
                return null;
            }

            if (rows.Format is not { } format)
            {
                reason = ExchangeRefusal.Rows;
                why = side + rows.Refusal;
                return null;
            }

            formats[i] = format;
        }

        object codec = _batch switch
        {
            Batch.Bucket => new BucketCodec(exchange, new SectionFormat(
                formats[0], parts, _keyOf as Func<StructuralRow, StructuralRow>,
                _grouped is { } grouped ? () => grouped.DeltaFormat as ITraceBlockFormat : null)),
            Batch.Pair => new DualBucketCodec(exchange, new SectionFormat(formats[0], parts), new SectionFormat(formats[1], parts)),
            Batch.WeightedRows => new WeightedRowsCodec(exchange, formats[0]),
            _ => new RowsCodec(exchange, formats[0]),
        };
        return (BatchCodec<TBatch>)codec;
    }
}

/// <summary>An exchange's codec as the build finishes it, whatever its batches are.</summary>
internal interface ICodecSource
{
    /// <summary>Make the codec, now that the compiler has attached every format; null, or why there is none.</summary>
    ExchangeProblem? Resolve();

    /// <summary>The exchange, as the groups of a cluster compare it.</summary>
    PlanFact Describe();
}

/// <summary>
/// The codec of one port. The port gets this when it is opened, and may ask for <see cref="Codec"/> only once
/// the replica is built. A codec keeps scratch arrays, so no two ports share one.
/// </summary>
internal sealed class CodecSource<TBatch>(string exchange, string label, string? view, ExchangePayload? payload) : ICodecSource
{
    private BatchCodec<TBatch>? _codec;

    /// <summary>What errors call the exchange.</summary>
    public string Exchange => exchange;

    /// <summary>The port's <see cref="ExchangePort{TBatch}.HeldBuckets"/>.</summary>
    public int Parts { get; set; } = 1;

    public BatchCodec<TBatch> Codec =>
        _codec ?? throw new InvalidOperationException($"exchange {exchange}: its codec was asked for before the circuit was built");

    public PlanFact Describe() =>
        new("exchange", exchange, $"view {view ?? "none"}: {payload?.Describe() ?? "says not what it sends"}");

    public ExchangeProblem? Resolve()
    {
        var reason = ExchangeRefusal.NoFormat;
        string? why = "it does not say what it sends";
        _codec = payload?.TryCreate<TBatch>(exchange, Parts, out reason, out why);
        return _codec is not null ? null : new ExchangeProblem(exchange, label, view, reason, why!);
    }
}

/// <summary>One exchange without a codec.</summary>
internal sealed record ExchangeProblem(string Exchange, string Label, string? View, ExchangeRefusal Reason, string Why)
{
    public override string ToString() => $"exchange {Exchange}{(View is null ? "" : ", view " + View)}: {Why}";
}

/// <summary>A circuit whose exchanges leave the process cannot be built: some of them send rows that have no byte encoding
/// (docs/design-distributed.md, D3).</summary>
public sealed class ExchangeFormatException : NotSupportedException
{
    internal ExchangeFormatException(IReadOnlyList<ExchangeProblem> problems)
        : base("the circuit cannot run over a transport: " + string.Join("; ", problems)) =>
        Problems = problems;

    internal IReadOnlyList<ExchangeProblem> Problems { get; }
}
