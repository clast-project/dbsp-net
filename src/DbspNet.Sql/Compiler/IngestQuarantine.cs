// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// What an ingest row error does (docs/design-data-errors.md, "Decision"). A batch error (the batch's
/// shape) always fails the whole batch.
/// </summary>
public enum IngestErrorPolicy
{
    /// <summary>The batch's good rows are pushed and each bad row is logged in <c>error_view</c>, in
    /// the same tick (the default).</summary>
    Quarantine,

    /// <summary>A row error rejects its whole batch: nothing is pushed (<c>DBSPNET_INGEST_ERRORS=reject</c>).</summary>
    Reject,
}

/// <summary>
/// The ingest-error policy a compile pins (<see cref="CompileOptions.IngestErrors"/> when set, else
/// <c>DBSPNET_INGEST_ERRORS</c>). Tests override it per thread, as <see cref="IngestValidation.Utf8"/>.
/// </summary>
internal static class IngestErrorPolicyMode
{
    // A test's override, flowing through its awaits; read once per compile.
    private static readonly AsyncLocal<IngestErrorPolicy?> Override = new();

    internal static IngestErrorPolicy Current
    {
        get => Override.Value ?? (DbspNet.Core.Configuration.DbspNetSettings.Current.IngestQuarantine
            ? IngestErrorPolicy.Quarantine
            : IngestErrorPolicy.Reject);
        set => Override.Value = value;
    }

    internal static void Reset() => Override.Value = null;

    /// <summary>The policy's name as a snapshot records it.</summary>
    internal static string Name(IngestErrorPolicy policy) =>
        policy == IngestErrorPolicy.Quarantine ? "quarantine" : "reject";
}

/// <summary>
/// The built-in <c>error_view</c> (docs/design-data-errors.md, "The error output"): Feldera's three
/// columns. Every program has it; a view may read it and an output may be declared on it. It is fed
/// by ingest row errors (under <see cref="IngestErrorPolicy.Quarantine"/>) and by rows dropped behind
/// a LATENESS watermark. Every row is an event at weight +1, never retracted.
/// </summary>
public static class ErrorView
{
    /// <summary>The table's name. Reserved: no program may declare a table or view of this name
    /// (in any case).</summary>
    public const string Name = "error_view";

    /// <summary>The message code of a row dropped behind a LATENESS watermark.</summary>
    public const string LateRowCode = "late_row";

    /// <summary><c>(table_or_view_name, message, metadata)</c>, every column VARCHAR NOT NULL.</summary>
    public static Schema Schema { get; } = new(
    [
        new SchemaColumn("table_or_view_name", new SqlVarcharType(null, Nullable: false)),
        new SchemaColumn("message", new SqlVarcharType(null, Nullable: false)),
        new SchemaColumn("metadata", new SqlVarcharType(null, Nullable: false)),
    ]);

    /// <summary>True when <paramref name="name"/> is <see cref="Name"/> in any case.</summary>
    public static bool IsReserved(string name) => string.Equals(name, Name, StringComparison.OrdinalIgnoreCase);
}

/// <summary>
/// The source a runner is pushing from, for the <c>source</c>, <c>offset</c> and <c>row</c> of an
/// error row's metadata: the connector's name and the version's offset. <see cref="RowBase"/> is the
/// number of rows already pushed from the version, so <c>row</c> is a row's position in the whole version.
/// </summary>
internal sealed class IngestSource(string name, string offset)
{
    public string Name { get; } = name;

    public string Offset { get; } = offset;

    public long RowBase { get; set; }
}

/// <summary>
/// The bad rows of one push, under <see cref="IngestErrorPolicy.Quarantine"/>: each check that would
/// have thrown records its error here instead (<see cref="Report"/>), and the push skips the row.
/// One error per row: the first in a fixed order (a weight error, then the columns left to right), so
/// every ingest path, push form and worker count logs the same error for the row. Rows are recorded
/// from the parallel decode's threads; a push without a bad row never takes the lock.
/// </summary>
internal sealed class RowFaults
{
    /// <summary>The order of a weight error (an <c>append_only</c> delete, a malformed weight): before
    /// every column.</summary>
    internal const int WeightOrder = -1;

    // Allocated at the first bad row. Written under the lock; read without it (IsBad, from the
    // parallel decode's threads).
    private volatile System.Collections.Concurrent.ConcurrentDictionary<long, Entry>? _rows;
    private volatile int _count;

    // The sink this collector goes back to once a push is done with it and found nothing, so a
    // clean push allocates nothing (the Nexmark B/ev gate: the good path costs 0 B/ev).
    private readonly IngestErrorSink? _owner;

    internal RowFaults(IngestErrorSink? owner = null) => _owner = owner;

    /// <summary>A push is done with this collector: when it holds nothing, it goes back to its sink
    /// for the next push. Called once per push, after its last use.</summary>
    internal void Release()
    {
        if (_count == 0)
        {
            _owner?.Return(this);
        }
    }

    /// <summary>Whether any row is bad.</summary>
    public bool Any => _count > 0;

    /// <summary>The number of bad rows.</summary>
    public int Count => _count;

    /// <summary>Under <see cref="IngestErrorPolicy.Reject"/> (<paramref name="faults"/> null) throw
    /// <paramref name="error"/>; else record it against its row.</summary>
    internal static void Report(RowFaults? faults, int order, InputContractException error)
    {
        if (faults is null)
        {
            throw error;
        }

        faults.Add(error.Row ?? 0, order, error);
    }

    /// <summary>Record <paramref name="error"/> against <paramref name="row"/>, keeping the row's
    /// error of the lowest <paramref name="order"/>.</summary>
    public void Add(long row, int order, InputContractException error)
    {
        lock (this)
        {
            _rows ??= new System.Collections.Concurrent.ConcurrentDictionary<long, Entry>();
            if (_rows.TryGetValue(row, out var e))
            {
                if (order < e.Order)
                {
                    _rows[row] = e with { Order = order, Error = error };
                }

                return;
            }

            _rows[row] = new Entry(order, error, null, 0, WeightKnown: true);
            _count = _rows.Count;
        }
    }

    /// <summary>Whether <paramref name="row"/> is bad.</summary>
    public bool IsBad(long row)
    {
        if (_count == 0)
        {
            return false;
        }

        return _rows!.ContainsKey(row);
    }

    /// <summary>The cells and weight of bad row <paramref name="row"/>, for its metadata (a row whose
    /// error is a malformed weight has none).</summary>
    public void Attach(long row, object?[] values, long weight)
    {
        lock (this)
        {
            if (_rows is not null && _rows.TryGetValue(row, out var e))
            {
                _rows[row] = e with
                {
                    Values = values,
                    Weight = weight,
                    WeightKnown = e.Error.Code != IngestErrorCode.MalformedWeight,
                };
            }
        }
    }

    /// <summary>The bad rows, by position.</summary>
    public List<(long Row, Entry Entry)> InRowOrder()
    {
        lock (this)
        {
            var list = new List<(long, Entry)>(_rows?.Count ?? 0);
            foreach (var (row, e) in (IEnumerable<KeyValuePair<long, Entry>>?)_rows ?? [])
            {
                list.Add((row, e));
            }

            list.Sort((a, b) => a.Item1.CompareTo(b.Item1));
            return list;
        }
    }

    /// <summary>Every bad row of <paramref name="other"/>, its position moved by <paramref name="shift"/>
    /// (a stream's later batch).</summary>
    public void AddAll(RowFaults other, long shift)
    {
        foreach (var (row, e) in other.InRowOrder())
        {
            lock (this)
            {
                _rows ??= new System.Collections.Concurrent.ConcurrentDictionary<long, Entry>();
                _rows[row + shift] = e with { Error = e.Error.AtRow(row + shift) };
                _count = _rows.Count;
            }
        }
    }

    /// <summary>One bad row: its error, and once the push has assembled it, its cells and weight.</summary>
    internal readonly record struct Entry(int Order, InputContractException Error, object?[]? Values, long Weight, bool WeightKnown);
}

/// <summary>
/// Rows a decoder has checked under <see cref="IngestErrorPolicy.Quarantine"/>: the good rows, and the
/// bad ones it skipped (<see cref="Faults"/>). <c>DecodeArrowDeltas</c> returns one, so a caller that
/// decodes on one thread and pushes on another (the pipelined runner) logs the bad rows when it pushes
/// them, in the same tick as the good ones.
/// </summary>
public sealed class DecodedDeltas : List<(object?[] Values, long Weight)>
{
    internal DecodedDeltas(int capacity)
        : base(capacity)
    {
    }

    /// <summary>The bad rows the decoder skipped; null when it found none (or the policy is reject).</summary>
    internal RowFaults? Faults { get; set; }

    /// <summary>The number of bad rows the decoder skipped.</summary>
    public int RejectedRows => Faults?.Count ?? 0;
}

/// <summary>
/// Builds <c>error_view</c> rows (docs/design-data-errors.md, "The error output"):
/// <list type="bullet">
/// <item><c>table_or_view_name</c>: the table's name;</item>
/// <item><c>message</c>: the error's stable code, then its text, then the column:
/// <c>invalid_utf8: VARCHAR value is not valid UTF-8 at byte 3 (column 's')</c>;</item>
/// <item><c>metadata</c>: compact JSON, keys in a fixed order:
/// <c>{"columns":{…},"weight":w,"source":s,"offset":o,"row":n}</c>. The columns are in schema order,
/// each value in Feldera's JSON format (DATE <c>"2024-01-31"</c>, TIMESTAMP
/// <c>"2024-01-31 12:00:00.5"</c> with 0, 3 or 6 fraction digits, TIME likewise, DECIMAL a number,
/// a non-finite DOUBLE a string). A value that cannot be so written is written raw: a DATE, TIMESTAMP
/// or TIME out of range as its days or microseconds, invalid UTF-8 with U+FFFD for each bad sequence.
/// <c>weight</c> is null for a malformed weight; <c>source</c> and <c>offset</c> are null for a push
/// made directly (not by a runner) and for a late row, as is <c>row</c> for a late row.</item>
/// </list>
/// </summary>
internal static class ErrorRows
{
    private static readonly JsonWriterOptions Options = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        Indented = false,
    };

    /// <summary>The error row of bad row <paramref name="row"/> of a push to <paramref name="table"/>.</summary>
    internal static object?[] Ingest(string table, Schema schema, long row, RowFaults.Entry e, IngestSource? source)
    {
        var error = e.Error;
        var message = error.Code is { } code
            ? $"{IngestErrors.Name(code)}: {error.Detail}"
            : error.Detail;
        if (error.Column is { } column)
        {
            message += $" (column '{column}')";
        }

        var metadata = Metadata(schema, e.Values, e.WeightKnown ? e.Weight : null, source?.Name, source?.Offset, row);
        return [Utf8String.Of(table), Utf8String.Of(message), Utf8String.Of(metadata)];
    }

    /// <summary>The error row of a row dropped behind the LATENESS watermark of
    /// <paramref name="table"/>'s column <paramref name="column"/>.</summary>
    internal static object?[] Late(string table, Schema schema, string column, object?[] values, long weight) =>
        [
            Utf8String.Of(table),
            Utf8String.Of(LateMessage(column)),
            Utf8String.Of(Metadata(schema, values, weight, source: null, offset: null, row: null)),
        ];

    /// <summary>A late row's message: Feldera's "Late row", with the LATENESS column.</summary>
    internal static string LateMessage(string column) => $"{ErrorView.LateRowCode}: Late row (column '{column}')";

    /// <summary>The metadata JSON (see the class remarks).</summary>
    internal static string Metadata(
        Schema schema, object?[]? values, long? weight, string? source, string? offset, long? row)
    {
        var buffer = new ArrayBufferWriter<byte>(256);
        using (var w = new Utf8JsonWriter(buffer, Options))
        {
            w.WriteStartObject();
            w.WritePropertyName("columns");
            if (values is null)
            {
                w.WriteNullValue();
            }
            else
            {
                w.WriteStartObject();
                for (var i = 0; i < schema.Count; i++)
                {
                    w.WritePropertyName(schema[i].Name);
                    WriteValue(w, i < values.Length ? values[i] : null, schema[i].Type);
                }

                w.WriteEndObject();
            }

            WriteNullable(w, "weight", weight);
            WriteNullable(w, "source", source);
            WriteNullable(w, "offset", offset);
            WriteNullable(w, "row", row);
            w.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    private static void WriteNullable(Utf8JsonWriter w, string name, long? value)
    {
        if (value is { } v)
        {
            w.WriteNumber(name, v);
        }
        else
        {
            w.WriteNull(name);
        }
    }

    private static void WriteNullable(Utf8JsonWriter w, string name, string? value)
    {
        if (value is not null)
        {
            w.WriteString(name, Sanitize(value));
        }
        else
        {
            w.WriteNull(name);
        }
    }

    // One cell, by its CLR value: an object?[] push may hold a value of the wrong type (wrong_type),
    // and an out-of-range temporal value is written raw.
    private static void WriteValue(Utf8JsonWriter w, object? v, SqlType type)
    {
        switch (v)
        {
            case null:
                w.WriteNullValue();
                break;
            case bool b:
                w.WriteBooleanValue(b);
                break;
            case int i:
                w.WriteNumberValue(i);
                break;
            case long l:
                w.WriteNumberValue(l);
                break;
            case short s:
                w.WriteNumberValue(s);
                break;
            case sbyte sb:
                w.WriteNumberValue(sb);
                break;
            case byte by:
                w.WriteNumberValue(by);
                break;
            case double d:
                if (double.IsFinite(d))
                {
                    w.WriteNumberValue(d);
                }
                else
                {
                    w.WriteStringValue(NonFinite(d));
                }

                break;
            case float f:
                if (float.IsFinite(f))
                {
                    w.WriteNumberValue(f);
                }
                else
                {
                    w.WriteStringValue(NonFinite(f));
                }

                break;
            case Decimal128 m:
                w.WriteRawValue(DecimalText(m.Mantissa, type is SqlDecimalType dt ? dt.Scale : 0), skipInputValidation: true);
                break;
            case Utf8String u:
                // Invalid UTF-8 decodes with U+FFFD for each bad sequence.
                w.WriteStringValue(Encoding.UTF8.GetString(u.Span));
                break;
            case string str:
                w.WriteStringValue(Sanitize(str));
                break;
            case Date32 date:
                if (TemporalRange.InRange(date))
                {
                    w.WriteStringValue(date.ToString());
                }
                else
                {
                    w.WriteNumberValue(date.Days);
                }

                break;
            case Timestamp ts:
                if (TemporalRange.InRange(ts))
                {
                    var instant = new DateTime(ts.Microseconds * 10 + DateTime.UnixEpoch.Ticks, DateTimeKind.Unspecified);
                    w.WriteStringValue(instant.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + Fraction(ts.Microseconds));
                }
                else
                {
                    w.WriteNumberValue(ts.Microseconds);
                }

                break;
            case Time64 t:
                if (IngestValidation.InDay(t.Microseconds))
                {
                    var tod = new TimeOnly(t.Microseconds * 10);
                    w.WriteStringValue(tod.ToString("HH:mm:ss", CultureInfo.InvariantCulture) + Fraction(t.Microseconds));
                }
                else
                {
                    w.WriteNumberValue(t.Microseconds);
                }

                break;
            default:
                w.WriteStringValue(Sanitize(Convert.ToString(v, CultureInfo.InvariantCulture) ?? string.Empty));
                break;
        }
    }

    // chrono's %.f on a microsecond value: nothing for a whole second, else 3 digits when they lose
    // nothing, else 6.
    private static string Fraction(long micros)
    {
        var us = (int)(((micros % 1_000_000) + 1_000_000) % 1_000_000);
        return us == 0 ? string.Empty
            : us % 1000 == 0 ? "." + (us / 1000).ToString("D3", CultureInfo.InvariantCulture)
            : "." + us.ToString("D6", CultureInfo.InvariantCulture);
    }

    private static string NonFinite(double d) => double.IsNaN(d) ? "NaN" : d > 0 ? "Infinity" : "-Infinity";

    // A DECIMAL's mantissa and scale as a JSON number: the digits, with the point `scale` from the right.
    internal static string DecimalText(Int128 mantissa, int scale)
    {
        var negative = mantissa < 0;
        var digits = (negative ? -(UInt128)mantissa : (UInt128)mantissa).ToString(CultureInfo.InvariantCulture);
        if (scale > 0)
        {
            if (digits.Length <= scale)
            {
                digits = new string('0', scale - digits.Length + 1) + digits;
            }

            digits = digits[..^scale] + "." + digits[^scale..];
        }

        return negative ? "-" + digits : digits;
    }

    // A lone surrogate, which the JSON writer refuses, as U+FFFD (what UTF-8 encoding would make of it).
    private static string Sanitize(string s) =>
        IngestValidation.IsValidUtf16(s) ? s : Encoding.UTF8.GetString(Encoding.UTF8.GetBytes(s));
}

/// <summary>A table's ingest errors so far (the runner's <c>/stats</c>).</summary>
/// <param name="Table">The table.</param>
/// <param name="IngestErrors">Row errors (each bad row, logged or, under reject, in a rejected batch)
/// plus rejected batches.</param>
/// <param name="LateRows">Rows dropped behind the table's LATENESS watermarks.</param>
/// <param name="LastError">The last error's message (<c>code: text (column 'c')</c>), or null.</param>
public sealed record IngestErrorStat(string Table, long IngestErrors, long LateRows, string? LastError);

/// <summary>
/// One compiled circuit's ingest errors: the policy it was compiled under, where a quarantined row's
/// error row goes (the <c>error_view</c> input, when the circuit has one), and the per-table counters
/// for <c>/stats</c>. Shared by every source table of the circuit.
/// </summary>
internal sealed class IngestErrorSink
{
    private readonly object _gate = new();
    private readonly Dictionary<string, Counters> _tables = new(StringComparer.Ordinal);
    private readonly List<LateCounter> _late = [];

    internal IngestErrorSink(IngestErrorPolicy policy) => Policy = policy;

    /// <summary>The policy the circuit was compiled under.</summary>
    public IngestErrorPolicy Policy { get; }

    /// <summary>Where error rows go: pushes one encoded Z-set of them into the <c>error_view</c> input.
    /// Null when nothing reads <c>error_view</c> (the rows are then only counted).</summary>
    internal Action<ZSet<StructuralRow, Z64>>? Push { get; set; }

    /// <summary>Drops the error rows queued since the last step (a runner that rejects a version
    /// discards the version's queued pushes, its error rows among them: one source per tick).</summary>
    internal Action? Discard { get; set; }

    /// <summary>Raised for each error (a logged row or a rejected batch): the table and its message.
    /// The runner logs them, rate-limited.</summary>
    internal event Action<string, string>? Logged;

    /// <summary>A fresh collector for a push under <see cref="IngestErrorPolicy.Quarantine"/>; null
    /// under reject, so the checks throw.</summary>
    internal RowFaults? NewFaults() =>
        Policy == IngestErrorPolicy.Quarantine ? Interlocked.Exchange(ref _spare, null) ?? new RowFaults(this) : null;

    // An empty collector a push released (RowFaults.Release), taken by the next; two pushes at once
    // (the pipelined runner's reader and engine threads) take it or allocate one.
    private RowFaults? _spare;

    internal void Return(RowFaults faults) => Volatile.Write(ref _spare, faults);

    /// <summary>Register a LATENESS operator's drop count for <paramref name="column"/> of
    /// <paramref name="table"/>.</summary>
    internal void RegisterLate(string table, string column, Func<long> droppedCount)
    {
        lock (_gate)
        {
            _late.Add(new LateCounter(table, ErrorRows.LateMessage(column), droppedCount));
        }
    }

    /// <summary>
    /// After a step: each row a LATENESS column dropped in it becomes its table's last error and is
    /// raised on <see cref="Logged"/>, whether or not anything reads <c>error_view</c>. Counted in
    /// <see cref="IngestErrorStat.LateRows"/>, not in <see cref="IngestErrorStat.IngestErrors"/>.
    /// </summary>
    internal void PublishLate()
    {
        if (_late.Count == 0)
        {
            return;
        }

        lock (_gate)
        {
            foreach (var late in _late)
            {
                var n = late.Count() - late.Published;
                if (n <= 0)
                {
                    continue;
                }

                late.Published += n;
                if (!_tables.TryGetValue(late.Table, out var c))
                {
                    _tables[late.Table] = c = new Counters();
                }

                c.Last = late.Message;
                for (var i = 0L; i < n; i++)
                {
                    Logged?.Invoke(late.Table, late.Message);
                }
            }
        }
    }

    /// <summary>Log every bad row of <paramref name="faults"/>, pushed to <paramref name="table"/>
    /// from <paramref name="source"/>, in <c>error_view</c>, and count them.</summary>
    internal void Log(string table, Schema schema, RowFaults faults, IngestSource? source)
    {
        var bad = faults.InRowOrder();
        if (bad.Count == 0)
        {
            return;
        }

        var rowBase = source?.RowBase ?? 0;
        ZSetBuilder<StructuralRow, Z64>? b = Push is null ? null : new ZSetBuilder<StructuralRow, Z64>(bad.Count);
        string? last = null;
        foreach (var (row, e) in bad)
        {
            var values = ErrorRows.Ingest(table, schema, rowBase + row, e, source);
            last = ((Utf8String)values[1]!).ToStringDecoded();
            b?.Add(StructuralRowCodec.Instance.BuildRow(ErrorView.Schema, values), Z64.One);
            if (_holding)
            {
                // A runner's version still being pushed (BeginVersion): its counts and log lines wait
                // for CommitVersion, as its error rows wait in the error_view input's queue.
                _held.Add((table, last));
            }
            else
            {
                Logged?.Invoke(table, last);
            }
        }

        if (b is not null)
        {
            Push!(b.Build());
        }

        if (!_holding)
        {
            Count(table, bad.Count, last);
        }
    }

    // BeginVersion..CommitVersion/DiscardVersion: the held errors (one per bad row). Runner-thread only.
    private readonly List<(string Table, string Message)> _held = [];
    private bool _holding;

    /// <summary>
    /// A runner starts pushing one source version, possibly several batches: until
    /// <see cref="CommitVersion"/> the row errors <see cref="Log"/> records are held, not counted or
    /// raised on <see cref="Logged"/>, so a later batch's batch error, which rejects the whole version
    /// (<see cref="DiscardVersion"/>), leaves no trace of the earlier batches' row errors.
    /// </summary>
    internal void BeginVersion()
    {
        _held.Clear();
        _holding = true;
    }

    /// <summary>The version is accepted: count and raise its held row errors, in order.</summary>
    internal void CommitVersion()
    {
        _holding = false;
        foreach (var (table, message) in _held)
        {
            Logged?.Invoke(table, message);
            Count(table, 1, message);
        }

        _held.Clear();
    }

    /// <summary>The version is rejected (its queued pushes, error rows included, are discarded):
    /// drop its held row errors.</summary>
    internal void DiscardVersion()
    {
        _holding = false;
        _held.Clear();
    }

    /// <summary>Count a rejected batch of <paramref name="table"/>: under reject a row error too, so
    /// it counts as one error, as any batch error does.</summary>
    internal void CountRejected(string table, InputContractException error)
    {
        var message = error.Code is { } code ? $"{IngestErrors.Name(code)}: {error.Detail}" : error.Detail;
        if (error.Column is { } column)
        {
            message += $" (column '{column}')";
        }

        Count(table, 1, message);
        Logged?.Invoke(table, message);
    }

    /// <summary>The counters of every table that has had an error or declares LATENESS.</summary>
    internal IReadOnlyList<IngestErrorStat> Stats()
    {
        lock (_gate)
        {
            var late = new Dictionary<string, long>(StringComparer.Ordinal);
            foreach (var l in _late)
            {
                late[l.Table] = late.GetValueOrDefault(l.Table) + l.Count();
            }

            var names = new SortedSet<string>(_tables.Keys, StringComparer.Ordinal);
            names.UnionWith(late.Keys);
            var stats = new List<IngestErrorStat>(names.Count);
            foreach (var name in names)
            {
                _tables.TryGetValue(name, out var c);
                stats.Add(new IngestErrorStat(name, c?.Errors ?? 0, late.GetValueOrDefault(name), c?.Last));
            }

            return stats;
        }
    }

    private void Count(string table, long n, string? last)
    {
        lock (_gate)
        {
            if (!_tables.TryGetValue(table, out var c))
            {
                _tables[table] = c = new Counters();
            }

            c.Errors += n;
            c.Last = last ?? c.Last;
        }
    }

    private sealed class Counters
    {
        public long Errors;
        public string? Last;
    }

    // One LATENESS column's drop count, and how many of its drops PublishLate has raised.
    private sealed class LateCounter(string table, string message, Func<long> count)
    {
        public string Table { get; } = table;
        public string Message { get; } = message;
        public Func<long> Count { get; } = count;
        public long Published;
    }
}

/// <summary>One LATENESS column's dropped rows, for <c>error_view</c>: the table and column, the
/// table's schema, the stream of rows dropped each tick (with their weights; null in a program that
/// doesn't read error_view), and the drop count.</summary>
internal sealed record LateSource(
    string Table, string Column, Schema Schema, DbspNet.Core.Circuit.Stream<ZSet<StructuralRow, Z64>>? Rows, Func<long> Dropped)
{
    /// <summary>The error row of each late row: +1 each, the row's weight in its metadata
    /// (docs/design-data-errors.md, "Weights").</summary>
    internal ZSet<StructuralRow, Z64> ToErrors(ZSet<StructuralRow, Z64> late)
    {
        if (late.IsEmpty)
        {
            return ZSet<StructuralRow, Z64>.Empty;
        }

        var b = new ZSetBuilder<StructuralRow, Z64>(late.Count);
        foreach (var (row, w) in late)
        {
            var values = new object?[Schema.Count];
            for (var i = 0; i < values.Length; i++)
            {
                values[i] = row[i];
            }

            b.Add(StructuralRowCodec.Instance.BuildRow(ErrorView.Schema, ErrorRows.Late(Table, Schema, Column, values, w.Value)), Z64.One);
        }

        return b.Build();
    }
}

/// <summary>
/// In a program that reads <c>error_view</c>: each tick, the error rows of one LATENESS column's
/// dropped rows (<see cref="LateSource.ToErrors"/>).
/// </summary>
internal sealed class LateErrorOperator(LateSource source, DbspNet.Core.Circuit.Stream<ZSet<StructuralRow, Z64>> output)
    : DbspNet.Core.Circuit.IOperator
{
    public void Step() => output.SetCurrent(source.ToErrors(source.Rows!.Current));
}

/// <summary>
/// A single query's <c>error_view</c> rows of the last tick (<see cref="CompiledQuery.Errors"/>): the
/// ingest errors pushed before the step, and the rows its LATENESS columns dropped.
/// </summary>
internal sealed class QueryErrorRows(
    Func<ZSet<StructuralRow, Z64>> ingest, IReadOnlyList<(LateSource Source, Func<ZSet<StructuralRow, Z64>> Rows)> late)
{
    public ZSet<StructuralRow, Z64> Current
    {
        get
        {
            var errors = ingest();
            foreach (var (source, rows) in late)
            {
                if (source.ToErrors(rows()) is { IsEmpty: false } lateErrors)
                {
                    errors = errors.IsEmpty ? lateErrors : errors + lateErrors;
                }
            }

            return errors;
        }
    }
}
